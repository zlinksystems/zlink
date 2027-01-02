import { ShutdownObservation, type RunningApplication } from './shutdown-observation';
import { logDiagnostic } from '../diagnostics/diagnostic-log';
import { ServiceWireFrameworkErrorCode } from '../foundation/service-wire-constants';
import { creationPreparationError } from '../creation-preparation-error';
import { scheduleDeadline, scheduleDeadlineAt } from '../execution/deadline-timer';
import { startActorTeardown } from '../actors/actor-runtime-state';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { ZLinkFrameworkException, ZLinkFrameworkErrorKind } from '../../contracts';
import { RequestRuntime } from '../foundation/request-runtime';
import { RuntimeDisposal } from '../disposal';
import { StoreProviderLifetime } from '../locations/store-provider-lifetime';
import { inspectRuntime } from '../internal-observation';
import type { ApplicationJobOrigin } from '../application-jobs/contracts';
import { currentApplicationJobOrigin } from '../application-jobs/application-job-queue-scope';
import { ZLinkDescriptorPublicationUnconfirmedError } from '../locations/descriptor-publication';
import { ZLinkOwnerLeaseReleaseDelayPendingError } from '../locations/owner-lease-release-delay';
import type { ZLinkLocationLifecycle } from '../locations/lifecycle';
import { ZLinkMeshNodeDescriptorConflictException } from '../spots/spot-node-runtime-manager';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import {
  type ActorRef,
  type RoutingId,
  type ZLinkSessionBindingIdentity,
  type ZLinkClientServerRuntime,
  type ZLinkFanoutRuntime,
  type ZLinkFrameworkLifecycleOptions,
  type ZLinkFrameworkRelocationOptions,
  type ZLinkFrameworkRelocationResult,
  type ZLinkFrameworkRuntime,
  type ZLinkFrameworkRuntimeStatus,
  type ZLinkFrameworkTerminationResult,
  type ZLinkListenerKind,
  type ZLinkListenerStatus,
  type ZLinkMeshNodeDescriptor,
  type ZLinkMessage,
  type ZLinkMessageFlowControl,
  type ZLinkMessageFlowLogMode,
  type ZLinkObservedStatus,
  type ZLinkRouteMeshRuntime,
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkRelocationReason,
  ZLinkFrameworkRuntimeState,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason,
  ZLinkObjectRole,
  ZLinkPeerState,
  ZLinkSpotCreateState,
  ZLinkSpotKind
} from '../../contracts';
import type { Type } from '../../contracts/Common/CoreTypes';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import { requireMessageFlowLogMode } from '../../contracts/Configuration/DiagnosticsValidation';
import {
  DEFAULT_ACTIVATION_CONCURRENCY_LIMIT,
  DEFAULT_HOST_CONTROL_TIMEOUT_MS
} from '../../contracts/Configuration/InternalDefaults';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import {
  zlinkDefaultLocationOptions,
  type ZLinkLocationRuntimeQuery
} from '../../contracts/Locations';
import { ZLINK_PROVIDER_MAX_PAGE_SIZE } from '../../contracts/Locations/Stores';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations/Writes';
import { createDeadlineExceededError, isAbortError, isDeadlineExceededError } from '../abort';
import { ZLinkActivationAdmission } from '../activation-admission';
import {
  type DefaultZLinkActorManager,
  type ZLinkActorManagerOptions,
  DefaultZLinkActorClient,
  publishInitialActorAuthority,
  ZLinkActorHandoffCoordinator,
  ZLinkActorTransferRegistry
} from '../actors';
import { messageFollowOwnerNodeRid, ownerFence } from '../actors/actor-message-follow-context';
import {
  ZLINK_INTERNAL_ACTOR_TRANSPORT_DELIVERY_GATE,
  type ZLinkInternalActorTransportDeliveryGate
} from '../actors/actor-transport-delivery-gate';
import { ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET } from '../actors/actor-packet-relay-wire';
import { ZLinkRuntimeAdmissionGate, type ZLinkMeshDispatchAdmission } from '../admission';
import {
  ZLINK_INTERNAL_APPLICATION_JOB_QUEUE_HANDLER_START_GATE,
  type ZLinkInternalApplicationJobQueueHandlerStartGate
} from '../application-jobs/application-job-queue-handler-start-gate';
import {
  releaseApplicationJobPermitBeforeHandler,
  runWithApplicationJobPermit
} from '../application-jobs/application-job-queue-scope';
import {
  type ZLinkBackendAdapterFactory,
  type ZLinkBackendContext,
  type ZLinkBackendMeshNode,
  meshActorSessionNodeAdapter,
  ZLinkNodeBackendAdapterFactory
} from '../backend';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import {
  RequestResult,
  SubmitResult,
  type ZLinkBackendMessageLike as MessageLike
} from '../backend/runtime-values';
import {
  DefaultZLinkChannelRuntimeOptions,
  ZLinkChannelRuntimeManager,
  ZLinkDispatchErrorReporter,
  ZLinkRuntimeRouteTransport,
  type ZLinkDispatchErrorSink
} from '../channels';
import type { ZLinkFrameworkRegistration } from '../configuration';
import {
  type ZLinkRuntimeEventPublisher,
  createDiagnosticsContext,
  createInboundFlow,
  currentOrCreateFlow,
  DefaultZLinkRuntimeEventPublisher,
  flowIfEnabled,
  messageFlowTracingEnabled,
  runWithFlow,
  traceHostShutdown,
  traceShutdownStep,
  isRelocationDebugEnabled,
  relocationDebug,
  ZLinkRuntimeMetrics,
  type ZLinkDiagnosticsContext,
  type ZLinkMessageFlowModeCell,
  type ZLinkRuntimeMetricMeshSnapshot
} from '../diagnostics';
import { METRIC_NAMES, MILLISECONDS_PER_SECOND } from '../diagnostics/runtime-metrics';
import { RuntimeEventQueue } from '../diagnostics/runtime-observation-queue';
import {
  messageFlowDelivery,
  openTelemetryLease,
  renewTelemetryLease,
  retireTelemetryLease
} from '../diagnostics/message-flow-delivery';
import {
  ZLinkClientServerRuntimeProjection,
  ZLinkFanoutRuntimeProjection
} from '../diagnostics/topology-runtime-projections';
import { ZLinkFrameworkExecutionState, ZLinkRuntimeTaskErrorSink } from '../execution';
import { ZLinkListenerRecords } from '../foundation/listener-records';
import {
  runtimeAcceptsWork,
  runtimeObservationIsTerminal,
  runtimeStateIsReady
} from '../foundation/runtime-state-projections';
import { ServiceRelocationAuthorityError } from '../foundation/service-relocation-coordinator';
import {
  MeshNodeRuntimeState,
  MeshPeerRuntimeState,
  OperationKind,
  ReadyDomain,
  ReceiveKind,
  type ReadyRecord,
  type ReceiveRecord
} from '../foundation/service-runtime-contracts';
import type {
  ServiceAsyncInstanceActivationAuthority,
  ServiceInstanceApplicationLifecycle
} from '../foundation/service-stateful-runtime';
import type { ServiceMessageFollowRecord } from '../foundation/service-stateful-wire-codec';
import {
  createInternalFrameworkException,
  internalFrameworkWireReply,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import {
  ZLinkAuthoritySpotRouteResolver,
  ZLinkOwnerCleanupError,
  type ZLinkLocationRuntime,
  type ZLinkStoreLocationResolvers
} from '../locations';
import {
  encodeOutboundCreationPayload,
  readFrameworkCreationPayload
} from '../messaging/creation-payload-codec';
import {
  decodeFrameworkPayloadMessage,
  encodeFrameworkPayloadMessage
} from '../messaging/payload-codec';
import { ZLinkSubmitStatus } from '../messaging/submission-result';
import {
  decodeRoutingId,
  encodeRoutingIdStorageHex,
  routingIdsEqual,
  toBackendRoutingId
} from '../routing-id';
import {
  DefaultZLinkSpotManager,
  ZLinkPublicSpotManager,
  ZLinkRuntimeSpotPublisherTransport,
  ZLinkSpotNodeRuntimeManager,
  registrationAcceptsNewActor,
  type ZLinkDetachedTaskRunner,
  type ZLinkSpotManagerOptions
} from '../spots';
import type { ZLinkSpotRouteResolver } from '../spots/spot-routing-internal';
import {
  DefaultZLinkBoundSessionFactory,
  ZLinkStreamBindingRuntime,
  ZLinkStreamRuntimeManager,
  type ZLinkStreamPayloadCodec
} from '../streams';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import {
  ZLinkUnconfirmedReservationTracker,
  runTargetCreationAdmission
} from '../locations/target-creation-settlement';
import { ZLinkActorPlacementCoordinator } from './actor-placement-coordinator';
import { ZLinkActorRuntimeOptionsFactory } from './actor-runtime-options-factory';
import { ZLinkActorTransferRuntime } from './actor-transfer-runtime';
import {
  ApplicationJobQueue,
  nodeEffectiveProcessorCount,
  resolveApplicationJobQueueConfiguration
} from './application-job-queue';
import { ZLinkBoundSessionRelay, type ZLinkBoundSessionRelayOptions } from './bound-session-relay';
import { ZLinkChannelRuntimeOptionsFactory } from './channel-runtime-options-factory';
import { ZLinkEntryActorRuntimeService } from './entry-actor-runtime';
import { HostCapacityStatusProjection } from './host-capacity-status';
import {
  InstanceReadyDrain,
  ZLinkInstanceActivationAuthority
} from './instance-activation-authority';
import { ZLinkLocationRuntimeOwner } from './location-runtime-owner';
import { MeshRouterResolver } from './mesh-router-resolver';
import {
  type ZLinkDrainForceReason,
  type ZLinkMeshDrainOutcome,
  ZLinkDrainingStatePublishError,
  ZLinkRetiringRollbackError,
  ZLinkRouteMeshRuntimeCoordinator
} from './route-mesh-runtime';
import { DefaultZLinkRouteMeshRuntimeOptions } from './route-mesh-runtime-options';
import { rollbackRuntimeStart, stopRuntimeParts } from './runtime-shutdown';
import {
  completesAfterReceive,
  publishOwnedSpotRoutes,
  ZLinkHostServiceRelocationRuntime,
  ZLinkRelocationDisabledError,
  ZLinkRelocationStateIncompatibleError
} from './service-relocation-host-runtime';
import { hasObjectClientCapability, selectObjectMesh } from './object-mesh-selection';
import { ZLinkHostSpotAddressTransport } from './spot-address-transport';
import { ZLinkSpotNodeRuntimeOptionsFactory } from './spot-node-runtime-options-factory';
import { ZLinkSpotRuntimeOptionsFactory } from './spot-runtime-options-factory';
import { ZLinkStatefulAuthorityRouteRuntime } from './stateful-authority-route-runtime';
import { ZLinkUserSpotCreationCoordinator } from './user-spot-creation-coordinator';
import { decodeStreamHeader } from '../streams/protocol';
import {
  admissionQueueSpotType,
  resolveSpotNodeObjectRole
} from '../../contracts/Configuration/RegistrationNormalizers';
import { AdmissionTickets } from '../streams/admission-tickets';
import { admissionQueueInstanceFactory } from '../streams/admission-queue-spot';

interface ActiveRelocationOperation {
  readonly mode: ZLinkFrameworkRelocationOptions['mode'];
  readonly targetVersion: bigint;
  promise: Promise<ZLinkFrameworkRelocationResult> | undefined;
}

interface HostShutdownDeadline {
  readonly signal: AbortSignal;
  readonly controller: AbortController;
  readonly at: number;
  readonly wallTime: Date;
  readonly timer: ReturnType<typeof scheduleDeadlineAt>;
}

export interface ZLinkFrameworkRuntimeLifecycle {
  readonly isStarted: boolean;
  readonly locationRuntimeQuery?: ZLinkLocationRuntimeQuery;
  start(): Promise<void>;
  stop(): Promise<void>;
}

export interface ZLinkFrameworkRuntimeHostOptions {
  readonly registration: ZLinkFrameworkRegistration;
  readonly lifecycleSink?: string[];
  readonly providerResolver?: ZLinkProviderResolver;
  readonly runtimeEventPublisher?: ZLinkRuntimeEventPublisher;
}

export class ZLinkFrameworkRuntimeHost
  implements ZLinkFrameworkRuntimeLifecycle, ZLinkFrameworkRuntime, ZLinkMessageFlowControl
{
  [inspectRuntime]() {
    return Object.freeze({
      ownerLeaseUsable: this.locationOwner.currentRuntime?.ownerLeaseUsable,
      ownerId: this.locationOwner.currentRuntime?.ownerId,
      hasOwnerToken: this.locationOwner.currentRuntime?.currentOwnerToken !== undefined,
      ownerAdmissionOpen: this.admission.ownerAdmissionOpen(),
      channelRuntimeStarted: this.channelRuntime !== undefined,
      actorRouteCache: this.actorClientLocationResolver?.[inspectRuntime](),
      fanoutStoreIsLocationStore:
        this.locationOwner.currentStores?.fanoutStore ===
        this.locationOwner.currentStores?.locationStore,
      fanoutStoreMethods: Object.freeze({
        update: typeof this.locationOwner.currentStores?.fanoutStore?.updateFanoutPublisher,
        remove: typeof this.locationOwner.currentStores?.fanoutStore?.removeFanoutPublisher,
        list: typeof this.locationOwner.currentStores?.fanoutStore?.listFanoutPublishers
      })
    });
  }

  private readonly backendAdapterFactory: ZLinkBackendAdapterFactory;
  private readonly lifecycleSink?: string[];
  executionState?: ZLinkFrameworkExecutionState;
  runtimeState = ZLinkFrameworkRuntimeState.Preparing;
  private runtimeStatus?: ZLinkFrameworkRuntimeStatus;
  private readonly runtimeObservationSource = Symbol('zlink.framework-runtime');
  private relocationDeadline?: Date;
  private shutdownDeadline?: HostShutdownDeadline;
  private runtimeRelocationResult?: ZLinkFrameworkRelocationResult;
  private runtimeTerminationResult?: ZLinkFrameworkTerminationResult;
  private relocationOperation?: ActiveRelocationOperation;
  private shutdownRequested = new AbortController();
  private readonly instanceReadyDrains = new Map<string, InstanceReadyDrain>();
  private outboundDraining = new AbortController();
  private relocationOperationKey?: string;
  private relocationOperationStartedAt?: number;
  private shutdownOperation?: Promise<ZLinkFrameworkTerminationResult>;
  private shutdownForced = false;
  private teardown = new RuntimeDisposal();
  private readonly ownedStores: ReturnType<typeof registeredRuntimeStores>;
  private shutdownOperationStartedAt?: number;
  private relocationTargetApplicationVersion?: bigint;
  private readonly runtimeObservers = new Set<RuntimeEventQueue<ZLinkFrameworkRuntimeStatus>>();
  channelRuntime?: ZLinkChannelRuntimeManager;
  spotNodeRuntime?: ZLinkSpotNodeRuntimeManager;
  private streamRuntime?: ZLinkStreamRuntimeManager;

  /** Installs a stream runtime without starting native nodes, for shutdown tests. */
  useStreamRuntimeForTesting(streamRuntime: ZLinkStreamRuntimeManager): void {
    this.streamRuntime = streamRuntime;
  }
  private statefulAuthorityRoutes?: ZLinkStatefulAuthorityRouteRuntime;
  readonly locationOwner: ZLinkLocationRuntimeOwner;
  private readonly meshRouters: MeshRouterResolver;
  readonly boundSessionRelay: ZLinkBoundSessionRelay;
  private readonly actorHandoff: ZLinkActorHandoffCoordinator;
  private readonly actorTransferRegistry: ZLinkActorTransferRegistry;
  private readonly actorTransferRuntime: ZLinkActorTransferRuntime;
  readonly serviceRelocation: ZLinkHostServiceRelocationRuntime;
  readonly entryActorRuntime: ZLinkEntryActorRuntimeService;
  private actorManager?: DefaultZLinkActorManager;
  actorPlacement?: ZLinkActorPlacementCoordinator;
  private spotManager?: DefaultZLinkSpotManager;
  private userSpotCoordinator?: ZLinkUserSpotCreationCoordinator;
  private ownerLeaseRecoveryRuntime?: ZLinkLocationRuntime;
  private registerUserSpotHandlers?: (runtime: ZLinkSpotNodeRuntimeManager) => void;
  private readonly destroyedActorRefs = new Map<string, ActorRef>();
  private readonly runtimeEventPublisher: ZLinkRuntimeEventPublisher;
  private readonly metrics: ZLinkRuntimeMetrics;
  readonly applicationJobQueue: ApplicationJobQueue;
  private readonly capacityStatus: HostCapacityStatusProjection;
  private readonly metricRegistrations: import('../diagnostics').ZLinkRuntimeMetricRegistration[] =
    [];
  readonly admission: ZLinkRuntimeAdmissionGate;
  private readonly activationAdmission = new ZLinkActivationAdmission(
    (meshName) =>
      this.options.registration.spotNodes.get(meshName)?.activationConcurrencyLimit ??
      DEFAULT_ACTIVATION_CONCURRENCY_LIMIT
  );
  private cachedLocationSpotRouteResolver?: ZLinkSpotRouteResolver;
  private actorClientLocationResolver?: ZLinkStoreLocationResolvers;
  private actorTransportDeliveryGate?: ZLinkInternalActorTransportDeliveryGate;
  // Shared, runtime-mutable message-flow mode cell — installed once so
  // setMessageFlowMode flips every surface live. Seeded from config at start().
  private readonly messageFlowModeCell: ZLinkMessageFlowModeCell = {
    mode: 'errors'
  };
  private telemetryLease = openTelemetryLease();
  private readonly diagnosticLease = () => this.telemetryLease;
  private readonly writeAuthority: ZLinkLocationLifecycle['writeAuthority'] = (...write) =>
    this.locationOwner.currentLifecycle?.writeAuthority(...write);
  private dispatchErrorReporters = new WeakMap<
    ZLinkDispatchErrorSink,
    ZLinkDispatchErrorReporter
  >();
  readonly runtimeOrPreStartErrorSink: ZLinkDispatchErrorSink = {
    reportRuntimeTaskException: (taskName: string, error: unknown) =>
      (this.errorSink ?? this.preStartErrorSink).reportRuntimeTaskException(taskName, error)
  };
  private cachedDiagnosticsContext?: ZLinkDiagnosticsContext;
  private readonly preStartErrorSink = new ZLinkRuntimeTaskErrorSink();
  readonly channelTransport = () => this.channelRuntime;
  readonly channelRuntimeOptions = new DefaultZLinkChannelRuntimeOptions(() => this.channelRuntime);
  readonly routeMeshRuntimeOptions = new DefaultZLinkRouteMeshRuntimeOptions(
    () => this.spotNodeRuntime
  );
  private readonly requests = new RequestRuntime();
  readonly routeTransport: ZLinkRuntimeRouteTransport;
  readonly spotAddressTransport: ZLinkHostSpotAddressTransport;
  readonly spotPublisherTransport = new ZLinkRuntimeSpotPublisherTransport(
    () => this.spotNodeRuntime
  );
  readonly streamBindingRuntime: ZLinkStreamBindingRuntime;
  readonly boundSessionFactory: DefaultZLinkBoundSessionFactory;
  readonly spotRouterChannelIdForMesh: (meshName: string) => string;
  readonly routeMeshRuntime: ZLinkRouteMeshRuntime;
  readonly clientServerRuntime: ZLinkClientServerRuntime;
  readonly fanoutRuntime: ZLinkFanoutRuntime;
  readonly routeMeshCoordinator: ZLinkRouteMeshRuntimeCoordinator;
  readonly options: ZLinkFrameworkRuntimeHostOptions;
  private readonly admissionTickets?: AdmissionTickets;

  constructor(options: ZLinkFrameworkRuntimeHostOptions, internalOptions?: unknown) {
    if (options.registration.admissionQueueRoute !== undefined) {
      const stream = options.registration.streamNodes.values().next().value!;
      this.admissionTickets = new AdmissionTickets(
        stream.admissionQueueKey!,
        stream.admissionQueuePreviousKey
      );
    }
    const registration = this.withAdmissionQueueFactory(options.registration);
    this.options = options = { ...options, registration };
    this.ownedStores = registeredRuntimeStores(registration);
    const factories = internalOptions as
      | {
          readonly spotNodeRuntime?: ZLinkSpotNodeRuntimeManager;
          readonly createBoundSessionRelay?: (
            options: ZLinkBoundSessionRelayOptions
          ) => ZLinkBoundSessionRelay;
          readonly createRouteMeshCoordinator?: (
            options: ConstructorParameters<typeof ZLinkRouteMeshRuntimeCoordinator>[0]
          ) => ZLinkRouteMeshRuntimeCoordinator;
          readonly createAdmissionGate?: (ownerOpen: () => boolean) => ZLinkRuntimeAdmissionGate;
        }
      | undefined;
    this.spotNodeRuntime = factories?.spotNodeRuntime;
    this.admission = (
      factories?.createAdmissionGate ?? ((ownerOpen) => new ZLinkRuntimeAdmissionGate(ownerOpen))
    )(() => this.ownerAdmissionOpen());
    // Spec 06 §7 and §13: a runtime that has not started rejects public calls with
    // InvalidOperation; one that stopped rejects them as shutting down.
    this.admission.setRuntimeRefusal(() =>
      this.executionState !== undefined
        ? undefined
        : this.runtimeState === ZLinkFrameworkRuntimeState.Preparing
          ? ZLinkFrameworkInternalErrorKind.InvalidOperation
          : ZLinkFrameworkInternalErrorKind.RuntimeShutdown
    );
    this.admission.setExecutionRuntime(() => this.locationOwner.currentRuntime);
    this.backendAdapterFactory = resolveBackendAdapterFactory(internalOptions);
    this.lifecycleSink = options.lifecycleSink;
    this.runtimeEventPublisher =
      options.runtimeEventPublisher ?? new DefaultZLinkRuntimeEventPublisher(this.diagnosticLease);
    this.metrics = new ZLinkRuntimeMetrics(options.registration.metrics?.meterProvider);
    const handlerStartGate = options.providerResolver?.get?.(
      ZLINK_INTERNAL_APPLICATION_JOB_QUEUE_HANDLER_START_GATE as unknown as Type<ZLinkInternalApplicationJobQueueHandlerStartGate>
    );
    this.applicationJobQueue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration(options.registration.applicationJobQueue, () =>
        nodeEffectiveProcessorCount(options.registration.worker?.maxThreads)
      ),
      undefined,
      handlerStartGate?.shouldHoldPermitBeforeHandler.bind(handlerStartGate),
      (error) =>
        (this.errorSink ?? this.preStartErrorSink).reportRuntimeTaskException(
          'logger-provider',
          error
        )
    );
    this.capacityStatus = new HostCapacityStatusProjection(
      options.registration.coreHwm,
      this.applicationJobQueue
    );
    this.clientServerRuntime = new ZLinkClientServerRuntimeProjection(
      () => this.channelRuntime,
      () => this.runtimeState,
      options.registration
    );
    this.fanoutRuntime = new ZLinkFanoutRuntimeProjection(
      () => this.channelRuntime,
      () => this.runtimeState,
      options.registration
    );
    this.meshRouters = new MeshRouterResolver(options.registration);
    this.spotRouterChannelIdForMesh = this.meshRouters.spotRouterChannelIdByMesh();
    this.routeTransport = new ZLinkRuntimeRouteTransport(
      () => {
        if (
          this.channelRuntime === undefined &&
          this.runtimeState === ZLinkFrameworkRuntimeState.Stopped
        ) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'Route channel runtime is stopped.'
          );
        }
        return this.channelRuntime;
      },
      (routerChannelId) => this.meshRouters.canUseRouterChannel(routerChannelId),
      () => this.spotNodeRuntime,
      { serializers: options.registration.messageSerializers },
      (meshName, targetNodeRid) =>
        this.meshRouters.classifyManualNodeTarget(meshName, targetNodeRid),
      (meshName, sourceNodeRid, parts) => this.submitLocalMeshRoute(meshName, sourceNodeRid, parts),
      this.metrics,
      () => this.flowCreationEnabled(),
      () => this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink),
      this.requests,
      this.diagnosticLease
    );
    this.spotAddressTransport = new ZLinkHostSpotAddressTransport({
      requests: this.requests,
      resolver: () => this.createLocationSpotRouteResolver(),
      requestSources: () => this.spotNodeRuntime?.locationAutoConnect?.requestSources,
      shutdownSignal: () => this.executionState?.abortController.signal,
      routed: this.routeTransport,
      meshNames: () =>
        [...this.options.registration.spotNodes]
          .filter(([, node]) => hasObjectClientCapability(node.objectRole))
          .map(([meshName]) => meshName),
      meshNode: (meshName) => this.spotNodeRuntime?.meshNode(meshName),
      completions: (meshName) => this.spotNodeRuntime?.meshCompletionTable(meshName),
      codecs: { serializers: options.registration.messageSerializers },
      defaultRequestTimeoutMs: options.registration.requestTimeoutMs,
      dispatchErrors: this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink)
    });
    this.locationOwner = new ZLinkLocationRuntimeOwner({
      diagnosticLease: this.diagnosticLease,
      registration: options.registration,
      storeLifetime: (provider) => this.ownedStores.get(provider),
      runtimeEventPublisher: this.runtimeEventPublisher,
      metrics: this.metrics,
      fallbackNodeRid: `node-${randomUUID()}`,
      detachedTaskRunner: this.detachedTaskRunner(),
      shutdownSignal: () => this.executionState?.abortController.signal,
      observeActorAuthorityVersion: (actorId, storeVersion) =>
        this.actorClientLocationResolver?.observeActorAuthorityVersion(actorId, storeVersion),
      observeSpotAuthorityVersion: (spotId, storeVersion) =>
        this.cachedLocationSpotRouteResolver?.observeAuthorityVersion?.(spotId, storeVersion),
      publishSpotRoute: (spotId, authority) =>
        publishOwnedSpotRoutes(
          this.spotNodeRuntime?.meshNode(authority.allocation.descriptor.meshName),
          String(spotId),
          authority
        )
    });
    this.streamBindingRuntime = new ZLinkStreamBindingRuntime({
      actorBindTimeoutMs: options.registration.requestTimeoutMs,
      disconnectTimeoutMs: options.registration.requestTimeoutMs,
      diagnosticLease: this.diagnosticLease,
      dispatchErrors: this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink),
      streamPayloadCodec: resolveStreamPayloadCodec(options.registration),
      streamCompression: options.registration.streamCompression,
      messageSerializers: options.registration.messageSerializers,
      sessionRelocationSealTimeoutMs:
        options.registration.locations.options.sessionRelocationSealTimeoutMs ??
        zlinkDefaultLocationOptions.sessionRelocationSealTimeoutMs,
      metrics: this.metrics,
      flowCreationEnabled: () => this.flowCreationEnabled(),
      errorSink: () => this.errorSink ?? this.preStartErrorSink,
      nativeActorMeshNameProvider: () =>
        this.options.registration.spotNodes.size === 1
          ? this.meshRouters.primaryMeshName()
          : undefined,
      actorAuthorityFenceResolver: async (actorId, signal, bindTarget) => {
        const resolver = this.createActorLocationResolver();
        if (resolver === undefined) return undefined;
        let route;
        if (bindTarget !== undefined) {
          route = await resolver.readActorSessionBindingRoute(bindTarget, signal);
        } else {
          const resolution = await resolver.resolveDirectActorRoute(actorId, signal);
          if (resolution.kind !== 'ready') return undefined;
          route = resolution.route;
        }
        return {
          authorityOwnerGeneration: route.authorityOwnerGeneration,
          ownerLeaseGeneration: route.ownerLeaseGeneration,
          ownerId: route.ownerId,
          ownerNodeGeneration: route.ownerNodeGeneration,
          authorityStoreVersion: route.authorityStoreVersion,
          actorType: route.actorType
        };
      },
      confirmRemoteActorSessionBinding: (actor, signal, options) => {
        const sessionNode = this.spotNodeRuntime?.resolveMeshNode(actor.meshName);
        return sessionNode === undefined
          ? Promise.resolve()
          : this.boundSessionRelay.actorPackets.confirmRemoteSessionBinding(actor, signal, options);
      },
      relay: (actor, header, payload, binding) =>
        this.boundSessionRelay.actorPackets.relayActorPacket(actor, header, payload, binding),
      shutdownSignal: () => this.shutdownRequested.signal,
      notifyDisconnected: (actor, signal, binding, authorityFence, shutdownSignal) =>
        this.boundSessionRelay.actorPackets.notifyBoundActorDisconnected(
          actor,
          signal,
          binding,
          authorityFence,
          shutdownSignal
        )
    });
    this.actorHandoff = new ZLinkActorHandoffCoordinator({
      requests: this.requests,
      relayMessageFollow: (...args) =>
        this.boundSessionRelay.actorPackets.relayMessageFollow(...args),
      messageFollowDurationMs: options.registration.locations.options.messageFollowDurationMs,
      requestTimeoutMs: options.registration.requestTimeoutMs,
      requestSource: (actorId) => {
        const owner = this.locationOwner.currentRuntime?.currentOwnerToken;
        const state = this.actorManager?.getState(actorId);
        const current = state?.nativeActorRef;
        const meshName = state?.meshName;
        const node =
          meshName === undefined ? undefined : this.spotNodeRuntime?.meshNode(meshName)?.status();
        if (
          owner === undefined ||
          state === undefined ||
          current === undefined ||
          meshName === undefined ||
          node === undefined ||
          state.locationGeneration === undefined ||
          !routingIdsEqual(node.routingId, current.nodeRid)
        ) {
          throw new ZLinkConfigurationException(
            `Actor '${actorId}' handoff requires a committed source owner fence.`
          );
        }
        return {
          meshName,
          objectGeneration: current.generation,
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration,
          nodeRid: String(current.nodeRid),
          nodeRidHex: encodeRoutingIdStorageHex(current.nodeRid),
          nodeGeneration: node.lifecycleGeneration,
          authorityOwnerGeneration: state.locationGeneration
        };
      },
      validateReplySource: (source) => {
        const owner = this.locationOwner.currentRuntime?.currentOwnerToken;
        const node = this.spotNodeRuntime?.meshNode(source.meshName)?.status();
        if (
          owner === undefined ||
          node === undefined ||
          owner.ownerId !== source.ownerId ||
          owner.leaseGeneration !== source.ownerLeaseGeneration ||
          node.lifecycleGeneration !== source.nodeGeneration
        ) {
          return false;
        }
        return routingIdsEqual(node.routingId, decodeRoutingId(source.nodeRid, source.nodeRidHex));
      },
      onMarker: (marker, actorId, index, context) => {
        if (marker === 'message_follow_relay' && context !== undefined) {
          this.actorTransportDeliveryGate?.recordMessageFollowRelay?.(actorId, context);
        }
        if (marker === 'message_follow_route_removed') {
          this.serviceRelocation.completeActorJoinSourceCleanup(actorId);
        }
        this.publishActorHandoffEvent({ marker, actorId, index });
      },
      onRequestFrame: (actorId, index, requestSeq, flags) => {
        this.publishActorHandoffEvent({
          marker: 'handoff_request_frame',
          actorId,
          index,
          requestSeq: requestSeq?.toString(),
          flags
        });
      },
      onMessageFollowRelayed: async (
        actorId,
        targetActorRef,
        context,
        origin,
        queuedMessages,
        queuedBytes
      ) => {
        try {
          const objectGeneration = BigInt(context.objectGeneration);
          if (targetActorRef.objectGeneration !== objectGeneration) {
            throw new Error(`Actor Message Follow changed object generation for '${actorId}'.`);
          }
          const sent = await this.spotNodeRuntime?.sendMessageFollowNotification(
            context.sourceOwner.meshName ?? '',
            messageFollowOwnerNodeRid(context.sourceOwner),
            origin.sourceNodeRid,
            {
              source: {
                kind: 'actor',
                actor: {
                  actorId,
                  generation: objectGeneration,
                  nodeRid: messageFollowOwnerNodeRid(context.sourceOwner)
                },
                targetNodeRid: messageFollowOwnerNodeRid(context.sourceOwner),
                targetNodeGeneration: BigInt(context.sourceOwner.nodeGeneration),
                authorityOwnerGeneration: BigInt(context.sourceOwner.authorityOwnerGeneration),
                ownerLeaseGeneration: BigInt(context.sourceOwner.ownerLeaseGeneration)
              },
              target: {
                kind: 'actor',
                actor: {
                  actorId,
                  generation: objectGeneration,
                  nodeRid: messageFollowOwnerNodeRid(context.targetOwner)
                },
                targetNodeRid: messageFollowOwnerNodeRid(context.targetOwner),
                targetNodeGeneration: BigInt(context.targetOwner.nodeGeneration),
                authorityOwnerGeneration: BigInt(context.targetOwner.authorityOwnerGeneration),
                ownerLeaseGeneration: BigInt(context.targetOwner.ownerLeaseGeneration)
              },
              hopCount: context.hopCount,
              queuedMessages,
              queuedBytes,
              originalOperation: origin.originalOperation,
              originalReplyRouteId: origin.originalReplyRouteId
            }
          );
          if (sent !== true) {
            throw new Error(
              `Actor Message Follow source runtime '${context.sourceOwner.nodeRid}' is unavailable.`
            );
          }
          return true;
        } catch (error) {
          this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
            'actor Message Follow notification',
            error
          );
          return false;
        }
      },
      isStaleActorRef: (actorId, actorRef) => {
        const state = this.actorManager?.getState(actorId);
        const current = state?.nativeActorRef;
        if (actorRef === undefined) return state?.remoteActorPacketTarget !== undefined;
        return (
          current !== undefined &&
          (current.generation !== actorRef.objectGeneration ||
            !routingIdsEqual(current.nodeRid, actorRef.nodeRid))
        );
      },
      isCurrentHandoffTarget: (actorId, spotId) => {
        const currentSpotId = this.actorManager?.getState(actorId)?.spotId;
        return currentSpotId !== undefined && String(currentSpotId) === spotId;
      },
      isCurrentActorRef: (actorId, actorRef) => {
        const current = this.actorManager?.getState(actorId)?.nativeActorRef;
        return (
          current !== undefined &&
          current.generation === actorRef.objectGeneration &&
          routingIdsEqual(current.nodeRid, actorRef.nodeRid)
        );
      },
      currentOwnerFence: (actorId) => {
        const state = this.actorManager?.publishedState(actorId);
        const current = state?.nativeActorRef;
        const meshName = state?.meshName;
        const owner = this.locationOwner.currentRuntime?.currentOwnerToken;
        const node =
          meshName === undefined ? undefined : this.spotNodeRuntime?.meshNode(meshName)?.status();
        if (
          state === undefined ||
          meshName === undefined ||
          current === undefined ||
          owner === undefined ||
          node === undefined ||
          state.locationGeneration === undefined ||
          !routingIdsEqual(node.routingId, current.nodeRid)
        ) {
          return undefined;
        }
        return ownerFence({
          meshName,
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration,
          nodeRid: String(current.nodeRid),
          nodeRidHex: encodeRoutingIdStorageHex(current.nodeRid),
          nodeGeneration: node.lifecycleGeneration,
          authorityOwnerGeneration: state.locationGeneration
        });
      }
    });
    this.actorTransferRegistry = new ZLinkActorTransferRegistry(
      options.registration.spotNodes,
      options.providerResolver,
      options.registration.messageSerializers
    );
    this.boundSessionFactory = new DefaultZLinkBoundSessionFactory(this.streamBindingRuntime);
    const createBoundSessionRelay =
      factories?.createBoundSessionRelay ??
      ((relayOptions: ZLinkBoundSessionRelayOptions) => new ZLinkBoundSessionRelay(relayOptions));
    this.boundSessionRelay = createBoundSessionRelay({
      applicationJobQueue: this.applicationJobQueue,
      diagnosticLease: this.diagnosticLease,
      currentOwner: () => this.locationOwner.currentRuntime?.currentOwnerToken,
      admission: this.admission,
      requestTimeoutMs: options.registration.requestTimeoutMs,
      sessionRelocationSealTimeoutMs:
        options.registration.locations.options.sessionRelocationSealTimeoutMs ??
        zlinkDefaultLocationOptions.sessionRelocationSealTimeoutMs,
      routeTransport: this.routeTransport,
      streamBindingRuntime: () => this.streamBindingRuntime,
      meshRouters: this.meshRouters,
      actorManager: () => this.actorManager,
      spotManager: () => this.spotManager,
      spotNodeRuntime: () => this.spotNodeRuntime,
      detachedTaskRunner: this.detachedTaskRunner(),
      actorSessionNode: (actorId) => {
        const state = this.actorManager?.getState(actorId);
        const meshName =
          state?.meshName ??
          (state?.actorType === undefined
            ? undefined
            : this.meshRouters.actorMeshName(state.actorType));
        const runtime = this.spotNodeRuntime;
        const node = runtime?.resolveMeshNode(meshName);
        return node === undefined
          ? undefined
          : meshActorSessionNodeAdapter(node, runtime?.resolveMeshCompletionTable(meshName));
      },
      authorityStore: () => this.locationOwner.currentStores?.locationStore,
      destroyedActorRefs: this.destroyedActorRefs,
      errorSink: () => this.errorSink ?? this.preStartErrorSink
    });
    this.entryActorRuntime = new ZLinkEntryActorRuntimeService({
      actorManager: () => this.actorManager,
      spotManager: () => this.spotManager,
      spotNodeRuntime: () => this.spotNodeRuntime,
      streamBindingRuntime: this.streamBindingRuntime,
      boundSessionRelay: this.boundSessionRelay,
      reportPostCommitError: (error) =>
        (this.errorSink ?? this.preStartErrorSink).reportRuntimeTaskException(
          'entry actor commit',
          error
        ),
      shutdownSignal: () => this.executionState?.abortController.signal
    });
    this.actorTransferRuntime = new ZLinkActorTransferRuntime({
      diagnosticLease: this.diagnosticLease,
      routeTransport: this.routeTransport,
      flowCreationEnabled: () => this.flowCreationEnabled(),
      messageSerializers: options.registration.messageSerializers,
      spotManager: () => this.spotManager,
      actorManager: () => this.actorManager,
      requireMeshNode: (meshName) => this.requireMeshNode(meshName),
      notifyEntrySpotActorLeft: (actor, signal) =>
        this.spotNodeRuntime?.notifyEntrySpotActorLeft(actor, signal) ?? Promise.resolve(),
      locationLifecycle: () => this.locationOwner.currentLifecycle,
      spotRouteResolver: () => this.createLocationSpotRouteResolver(),
      actorHandoff: this.actorHandoff,
      authorityStore: () => this.locationOwner.currentStores?.locationStore,
      currentOwner: () => this.locationOwner.currentRuntime?.currentOwnerToken,
      sessionRelocationWire: () => this.serviceRelocation,
      clearRemoteActorPacketTarget: (actorId) =>
        this.boundSessionRelay.clearRemoteActorPacketTarget(actorId),
      prepareApplicationJob: async (preparationSignal, origin, payloadBytes) => {
        const runtimeSignal = this.executionState?.abortController.signal;
        const signal =
          runtimeSignal === undefined
            ? preparationSignal
            : AbortSignal.any([runtimeSignal, preparationSignal]);
        signal.throwIfAborted();
        const permit = this.applicationJobQueue.takeResident(origin);
        permit.markApplicationQueued(payloadBytes);
        let state: 'ready' | 'running' | 'closed' = 'ready';
        let closedReason: unknown;
        const abort = (): void => cancel(signal.reason);
        const cancel = (reason?: unknown): void => {
          if (state !== 'ready') return;
          state = 'closed';
          closedReason = reason;
          signal.removeEventListener('abort', abort);
          permit.releaseAfterInternalProcessing();
        };
        signal.addEventListener('abort', abort, { once: true });
        return {
          run: async <T>(operation: () => Promise<T>): Promise<T> => {
            if (state !== 'ready') {
              throw closedReason ?? new Error('Prepared application job is no longer runnable.');
            }
            state = 'running';
            signal.removeEventListener('abort', abort);
            try {
              return await runWithApplicationJobPermit(permit, operation);
            } finally {
              state = 'closed';
            }
          },
          cancel
        };
      },
      reportPostCommitError: (error) =>
        (this.errorSink ?? this.preStartErrorSink).reportRuntimeTaskException(
          'source actor departure',
          error
        ),
      shutdownSignal: () => this.executionState?.abortController.signal
    });
    this.serviceRelocation = new ZLinkHostServiceRelocationRuntime({
      diagnosticLease: this.diagnosticLease,
      requests: this.requests,
      flowCreationEnabled: () => this.flowCreationEnabled(),
      messageFlow: () => this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink).flow,
      dispatchErrors: () => this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink),
      registration: options.registration,
      shutdownRequested: () => this.shutdownRequested.signal,
      cleanupLeaseUsable: () => this.locationOwner.currentRuntime?.ownerLeaseUsable === true,
      shutdownDeadline: () => this.shutdownDeadline?.controller.signal,
      ensureEntryActivation: (meshName) => {
        const runtime = this.spotNodeRuntime;
        if (runtime === undefined) throw new Error('Relocation target runtime is not started.');
        return runtime.ensureEntryActivation(meshName);
      },
      requestPeerReconcile: (meshName, peerRid) =>
        this.spotNodeRuntime?.requestPeerReconcile(meshName, peerRid) ?? Promise.resolve(),
      sourceQuiescenceChanged: () => this.publishCurrentRuntimeStatus(),
      providerResolver: options.providerResolver,
      ownerLeaseRenewTimeoutMs: options.registration.locations.options.ownerLeaseRenewTimeoutMs,
      locationStore: () => this.locationOwner.currentStores?.locationStore,
      shutdownSignal: () => this.executionState?.abortController.signal,
      currentOwner: () => this.locationOwner.currentRuntime?.currentOwnerToken,
      previousOwnerLeaseGeneration: () =>
        this.locationOwner.currentRuntime?.previousOwnerLeaseGeneration,
      liveDescriptors: (meshName, signal) =>
        this.locationOwner.currentRuntime?.listLiveMeshNodes(meshName, signal) ??
        Promise.resolve([]),
      localDescriptor: (meshName) => this.spotNodeRuntime?.meshNodeDescriptor(meshName),
      meshNode: (meshName) => this.spotNodeRuntime?.meshNode(meshName),
      completions: (meshName) => this.spotNodeRuntime?.meshCompletionTable(meshName),
      spotManager: () => this.spotManager,
      acquireSpotReplayPermit: (payloadBytes) => {
        const permit = this.applicationJobQueue.takeResident('remote');
        permit.markApplicationQueued(payloadBytes);
        return permit;
      },
      actorManager: () => this.actorManager,
      actorTransfer: this.actorTransferRuntime,
      boundSessionRelocation: {
        receiveSeal: (value, signal, onInstalled) =>
          this.boundSessionRelay.boundSessions.receiveServiceWireSessionRelocationSeal(
            value,
            signal,
            onInstalled
          ),
        receiveRoute: (value) =>
          this.boundSessionRelay.boundSessions.receiveServiceWireSessionRelocationRoute(value),
        clear: () => this.boundSessionRelay.boundSessions.clearServiceWireSessionRelocations()
      },
      trackInstanceSpot: (input) => this.locationOwner.currentLifecycle?.trackInstanceSpot(input),
      confirmAuthority: (key, authority) =>
        this.locationOwner.currentLifecycle?.confirmAuthority(key, authority),
      forgetSpotAuthority: (meshName, spotId) =>
        this.locationOwner.currentLifecycle?.forgetSpotAuthority(meshName, spotId),
      writeAuthority: this.writeAuthority,
      readBackAuthority: (...read) =>
        this.locationOwner.currentLifecycle?.readBackAuthority(...read),
      observeActorAuthorityVersion: (actorId, storeVersion) =>
        this.actorClientLocationResolver?.observeActorAuthorityVersion(actorId, storeVersion),
      runtimeEventPublisher: this.runtimeEventPublisher,
      metrics: this.metrics,
      activationAdmission: this.activationAdmission
    });
    this.routeMeshCoordinator = (
      factories?.createRouteMeshCoordinator ??
      ((meshOptions) => new ZLinkRouteMeshRuntimeCoordinator(meshOptions))
    )({
      diagnosticLease: this.diagnosticLease,
      meshNames: [...options.registration.spotNodes.keys()],
      meshOptions: options.registration.spotNodes,
      meshNode: (meshName) => this.spotNodeRuntime?.meshNode(meshName),
      meshNodeDescriptor: (meshName) => this.spotNodeRuntime?.meshNodeDescriptor(meshName),
      localPlacementCounts: (meshName) => {
        const spotManager = this.spotManager;
        const actorManager = this.actorManager;
        if (spotManager === undefined || actorManager === undefined) return undefined;
        return {
          activeActorCount: actorManager.activeActorCount(meshName),
          activeSpotCount: spotManager.activeSpotCount(meshName)
        };
      },
      isLocationStoreHealthy: () => {
        if (!hasConfiguredLocationStore(options.registration)) {
          return true;
        }
        const runtime = this.locationOwner.currentRuntime;
        return runtime !== undefined && runtime.ownerLeaseUsable && runtime.lastError === undefined;
      },
      hostState: () => this.runtimeState,
      admission: this.admission,
      activationAdmission: this.activationAdmission,
      publishRetiring: (meshName, signal) => this.publishMeshRetiring(meshName, signal),
      rollbackRetiring: (meshName, signal) => this.publishMeshServing(meshName, signal),
      publishDraining: (meshName, signal) => this.publishMeshDraining(meshName, signal),
      publishHostDraining: (signal) => this.publishHostDraining(signal),
      drainResources: (meshName, signal, stopStartingSignal) =>
        this.performMeshDrain(meshName, signal, stopStartingSignal),
      awaitSentRequests: (signal) =>
        awaitWithDrainSignal(this.requests.registry.sentRequests.answered(), signal),
      drainUnscopedStreams: (signal, deadline) =>
        this.streamRuntime?.notifyUnscopedServerDrain(signal, {
          wallTime: deadline,
          signal
        }) ?? Promise.resolve(),
      shutdownResources: (meshName, signal) => this.performMeshShutdown(meshName, signal),
      cleanupHostResources: (signal) => this.cleanupOwnerForDrain(signal),
      forceStopResources: (meshName, reason, signal) =>
        this.performMeshShutdown(meshName, signal, reason)
    });
    this.metricRegistrations.push(
      this.metrics.registerHostState(() => runtimeStateMetricName(this.runtimeState)),
      this.metrics.registerHostCapacity(() =>
        this.capacityStatus.snapshot(this.context?.getCoreHwmBudgetSnapshot())
      ),
      this.metrics.registerApplicationJobQueuePressure(() => this.applicationJobQueue.snapshot()),
      this.metrics.registerMeshSnapshots(() => this.runtimeMetricMeshSnapshots())
    );
    this.routeMeshRuntime = this.routeMeshCoordinator;
  }

  get isStarted(): boolean {
    return this.executionState !== undefined && !this.executionState.abortController.signal.aborted;
  }

  get status(): ZLinkFrameworkRuntimeStatus {
    return this.publishCurrentRuntimeStatus();
  }

  private buildRuntimeStatus(): ZLinkFrameworkRuntimeStatus {
    const deadline =
      this.runtimeState === ZLinkFrameworkRuntimeState.Stopped
        ? undefined
        : (this.shutdownDeadline?.wallTime ?? this.relocationDeadline);
    return {
      state: this.runtimeState,
      isReady: runtimeStateIsReady(this.runtimeState),
      acceptingWork: runtimeAcceptsWork(this.runtimeState, this.admission.acceptsNewWork),
      capacity: this.capacityStatus.snapshot(this.context?.getCoreHwmBudgetSnapshot()),
      safeToShutdown: this.serviceRelocation.isSafeToShutdown(),
      deadline: deadline === undefined ? undefined : new Date(deadline.getTime()),
      relocationResult: this.runtimeRelocationResult,
      terminationResult: this.runtimeTerminationResult,
      sequence: this.runtimeStatus?.sequence ?? 0n,
      observedAt: this.runtimeStatus?.observedAt ?? new Date()
    };
  }

  // Bound listener records of the current runtime generation.
  private listenerRecords = new ZLinkListenerRecords();

  getListenerStatus(kind: ZLinkListenerKind, name: string): ZLinkListenerStatus {
    const endpoint = this.listenerRecords.endpoint(kind, name);
    if (endpoint === undefined || endpoint.length === 0) {
      throw new ZLinkConfigurationException(
        `Listener '${kind}:${name}' is not configured or has not bound.`
      );
    }
    return { kind, name, endpoint, observedAt: new Date() };
  }

  observe(signal?: AbortSignal): AsyncIterable<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>> {
    const status = this.status;
    const queue = new RuntimeEventQueue<ZLinkFrameworkRuntimeStatus>(undefined, signal);
    this.runtimeObservers.add(queue);
    queue.onClose(() => this.runtimeObservers.delete(queue));
    this.publishRuntimeStatus(queue, status);
    return queue;
  }

  resetCapacityMetrics(): void {
    const context = this.context;
    if (context === undefined) {
      throw new Error('Capacity metrics reset requires a started Framework runtime.');
    }
    this.capacityStatus.reset(() => context.resetCoreHwmBudgetMetrics());
    this.streamRuntime?.resetAuthenticationAdmissionMetrics();
  }

  relocate(options: ZLinkFrameworkRelocationOptions): Promise<ZLinkFrameworkRelocationResult> {
    const effectiveTargetApplicationVersion = validateRelocationOptions(
      options,
      this.options.registration.applicationVersion
    );
    const deadlineMs = options.deadlineMs ?? DEFAULT_HOST_CONTROL_TIMEOUT_MS;
    if (!Number.isFinite(deadlineMs) || deadlineMs <= 0) {
      return Promise.reject(new RangeError('Relocation deadlineMs must be greater than zero.'));
    }
    if (this.runtimeRelocationResult?.outcome === ZLinkFrameworkRelocationOutcome.Relocated) {
      return Promise.resolve(this.runtimeRelocationResult);
    }
    if (this.shutdownOperation !== undefined) {
      return Promise.resolve({
        mode: options.mode,
        effectiveTargetApplicationVersion,
        outcome: ZLinkFrameworkRelocationOutcome.Blocked,
        reason: ZLinkFrameworkRelocationReason.ShutdownRequested
      });
    }
    const operationKey = `${options.mode}:${effectiveTargetApplicationVersion}`;
    if (this.relocationOperation !== undefined) {
      if (this.relocationOperationKey === operationKey) {
        return waitForRuntimeOperation(this.relocationOperation.promise!, options.signal);
      }
      return Promise.resolve({
        mode: options.mode,
        effectiveTargetApplicationVersion,
        outcome: ZLinkFrameworkRelocationOutcome.Blocked,
        reason: ZLinkFrameworkRelocationReason.OperationInProgress
      });
    }
    if (this.runtimeState !== ZLinkFrameworkRuntimeState.Serving) {
      return Promise.resolve({
        mode: options.mode,
        effectiveTargetApplicationVersion,
        outcome: ZLinkFrameworkRelocationOutcome.Blocked,
        reason:
          this.runtimeState === ZLinkFrameworkRuntimeState.Relocating
            ? ZLinkFrameworkRelocationReason.OperationInProgress
            : ZLinkFrameworkRelocationReason.RuntimeNotReady
      });
    }
    if (!this.admission.acceptsNewWork) {
      return Promise.resolve({
        mode: options.mode,
        effectiveTargetApplicationVersion,
        outcome: ZLinkFrameworkRelocationOutcome.Blocked,
        reason: ZLinkFrameworkRelocationReason.StoreUnavailable
      });
    }
    if (hasUnsupportedManualTopology(this.options.registration)) {
      return Promise.resolve({
        mode: options.mode,
        effectiveTargetApplicationVersion,
        outcome: ZLinkFrameworkRelocationOutcome.Blocked,
        reason: ZLinkFrameworkRelocationReason.ManualTopologyUnsupported
      });
    }
    this.relocationDeadline = new Date(Date.now() + deadlineMs);
    this.relocationTargetApplicationVersion = effectiveTargetApplicationVersion;
    this.relocationOperationKey = operationKey;
    this.relocationOperationStartedAt = performance.now();
    const operation: ActiveRelocationOperation = {
      mode: options.mode,
      targetVersion: effectiveTargetApplicationVersion,
      promise: undefined
    };
    this.relocationOperation = operation;
    operation.promise = (async () => {
      await Promise.resolve();
      const endSpotTracking =
        typeof this.spotManager?.beginRelocationDiscardTracking === 'function'
          ? this.spotManager.beginRelocationDiscardTracking()
          : undefined;
      const endDiscardTracking =
        typeof this.actorManager?.beginRelocationDiscardTracking === 'function'
          ? this.actorManager.beginRelocationDiscardTracking()
          : undefined;
      try {
        return await this.runRelocation(
          operation.mode,
          operation.targetVersion,
          deadlineMs,
          this.shutdownRequested.signal
        );
      } finally {
        endSpotTracking?.();
        endDiscardTracking?.();
        if (this.relocationOperation === operation) {
          this.relocationOperation = undefined;
          this.relocationOperationKey = undefined;
          this.relocationOperationStartedAt = undefined;
        }
      }
    })();
    return waitForRuntimeOperation(operation.promise, options.signal);
  }

  shutdown(options?: ZLinkFrameworkLifecycleOptions): Promise<ZLinkFrameworkTerminationResult> {
    const deadlineMs = options?.deadlineMs ?? DEFAULT_HOST_CONTROL_TIMEOUT_MS;
    if (!Number.isFinite(deadlineMs) || deadlineMs <= 0) {
      return Promise.reject(new RangeError('Shutdown deadlineMs must be greater than zero.'));
    }
    if (this.shutdownOperation === undefined) {
      if (isRelocationDebugEnabled()) {
        const nodes = this.streamRuntime?.shutdownSnapshot() ?? [];
        relocationDebug('host.shutdown.start', { deadlineMs, nodes }, this.telemetryLease);
        for (const node of nodes) {
          for (const session of node.sessions) {
            relocationDebug(
              'host.shutdown.session',
              {
                nodeName: node.nodeName,
                meshName: node.meshName,
                ...session
              },
              this.telemetryLease
            );
          }
        }
      }
      this.shutdownOperationStartedAt = performance.now();
      const teardown = this.teardown.operation;
      this.shutdownOperation = this.runShutdown(deadlineMs, teardown);
    }
    return waitForRuntimeOperation(this.shutdownOperation, options?.signal);
  }

  private async runRelocation(
    mode: ZLinkFrameworkRelocationMode,
    effectiveTargetApplicationVersion: bigint,
    deadlineMs: number,
    stopStartingSignal: AbortSignal
  ): Promise<ZLinkFrameworkRelocationResult> {
    if (!this.isStarted) {
      return this.completeRelocation(
        blockedRelocation(
          mode,
          effectiveTargetApplicationVersion,
          ZLinkFrameworkRelocationReason.RuntimeNotReady
        )
      );
    }
    const deadlineAtMs = performance.now() + deadlineMs;
    const remainingDeadlineMs = () => Math.max(1, deadlineAtMs - performance.now());
    const admission = this.admission as ZLinkRuntimeAdmissionGate | undefined;
    try {
      for (;;) {
        // Step 1 (admission OPEN): check unfinished relocation and target availability.
        // In-flight membership operations count as stateful work needing a target.
        // Runtime weight changes publish a newer descriptor asynchronously. A
        // maintenance operation must observe that publication before it writes
        // Retiring/Draining, otherwise two descriptor revisions can race and
        // make a valid drain look like a Store failure.
        if (await this.serviceRelocation.hasUnfinishedRelocation(stopStartingSignal)) {
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.OperationInProgress
            )
          );
        }
        await this.spotNodeRuntime?.waitForRuntimeWeightPublication();
        if (this.isRelocationShutdownRequested(stopStartingSignal)) {
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.ShutdownRequested
            )
          );
        }
        const blocker = await this.preflightAutomaticPeerReadiness(
          deadlineAtMs,
          effectiveTargetApplicationVersion,
          stopStartingSignal
        );
        if (this.isRelocationShutdownRequested(stopStartingSignal)) {
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.ShutdownRequested
            )
          );
        }
        if (blocker !== undefined) {
          return this.resetBlockedRelocation(
            blockedRelocation(mode, effectiveTargetApplicationVersion, blocker)
          );
        }

        // Step 2 (close & wait): publish Retiring descriptor, close membership admission,
        // and wait for already-accepted create, Join, and LeaveActor operations to settle.
        const descriptorPreparation =
          await this.routeMeshCoordinator.prepareHostRetire(remainingDeadlineMs());
        if (descriptorPreparation !== 'prepared') {
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              descriptorPreparation === 'deadline_exceeded'
                ? ZLinkFrameworkRelocationReason.DeadlineExceeded
                : ZLinkFrameworkRelocationReason.StoreUnavailable
            )
          );
        }
        if (this.isRelocationShutdownRequested(stopStartingSignal)) {
          this.clearRetiringPrepared();
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.ShutdownRequested
            )
          );
        }
        // Host relocation §7: close new create, Join, and LeaveActor admissions
        // before waiting for already-accepted ones to settle, then recheck before
        // fixing inventory and transitioning to Relocating.
        admission?.closeMembershipAdmission(ZLinkFrameworkInternalErrorKind.SpotMoving);
        const drainController = new AbortController();
        const onStopRequested = () =>
          drainController.abort(stopStartingSignal.reason ?? new Error('Shutdown requested.'));
        if (this.isRelocationShutdownRequested(stopStartingSignal)) {
          onStopRequested();
        } else {
          stopStartingSignal.addEventListener('abort', onStopRequested, { once: true });
        }
        const drainTimer = scheduleDeadline(
          () =>
            drainController.abort(
              createDeadlineExceededError(
                'Deadline exceeded waiting for accepted membership operations before relocation.'
              )
            ),
          remainingDeadlineMs()
        );
        try {
          await awaitWithDrainSignal(
            admission?.awaitMembershipDrain(drainController.signal),
            drainController.signal
          );
        } finally {
          drainTimer.cancel();
          stopStartingSignal.removeEventListener('abort', onStopRequested);
        }

        // Step 3 (closed recheck & commit): recheck shutdown, unfinished relocation,
        // and target readiness using settled committed inventory before Relocating.
        if (this.isRelocationShutdownRequested(stopStartingSignal)) {
          this.clearRetiringPrepared();
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.ShutdownRequested
            )
          );
        }
        if (await this.serviceRelocation.hasUnfinishedRelocation(stopStartingSignal)) {
          if (this.isRelocationShutdownRequested(stopStartingSignal)) {
            this.clearRetiringPrepared();
            return this.resetBlockedRelocation(
              blockedRelocation(
                mode,
                effectiveTargetApplicationVersion,
                ZLinkFrameworkRelocationReason.ShutdownRequested
              )
            );
          }
          await this.rollbackRetiring(deadlineMs);
          if (
            this.isRelocationShutdownRequested(stopStartingSignal) ||
            this.shutdownOperation !== undefined
          ) {
            return this.resetBlockedRelocation(
              blockedRelocation(
                mode,
                effectiveTargetApplicationVersion,
                ZLinkFrameworkRelocationReason.ShutdownRequested
              )
            );
          }
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.OperationInProgress
            )
          );
        }
        const recheckBlocker = await this.recheckAutomaticPeerReadinessOnce(
          effectiveTargetApplicationVersion
        );
        if (this.isRelocationShutdownRequested(stopStartingSignal)) {
          this.clearRetiringPrepared();
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.ShutdownRequested
            )
          );
        }
        if (recheckBlocker !== undefined) {
          await this.rollbackRetiring(deadlineMs);
          if (
            this.isRelocationShutdownRequested(stopStartingSignal) ||
            this.shutdownOperation !== undefined
          ) {
            return this.resetBlockedRelocation(
              blockedRelocation(
                mode,
                effectiveTargetApplicationVersion,
                ZLinkFrameworkRelocationReason.ShutdownRequested
              )
            );
          }
          admission?.openMembershipAdmission();
          if (recheckBlocker === ZLinkFrameworkRelocationReason.RelocationDisabled) {
            return this.resetBlockedRelocation(
              blockedRelocation(mode, effectiveTargetApplicationVersion, recheckBlocker)
            );
          }
          if (!this.hasLocalStatefulRelocationWork()) {
            continue;
          }
          if (performance.now() >= deadlineAtMs) {
            return this.resetBlockedRelocation(
              blockedRelocation(mode, effectiveTargetApplicationVersion, recheckBlocker)
            );
          }
          const pollIntervalMs =
            this.options.registration.locations.options.pollingIntervalMs ??
            zlinkDefaultLocationOptions.pollingIntervalMs;
          await waitForPreflightPoll(
            Math.min(pollIntervalMs, Math.max(1, deadlineAtMs - performance.now())),
            stopStartingSignal
          );
          if (this.isRelocationShutdownRequested(stopStartingSignal)) {
            return this.resetBlockedRelocation(
              blockedRelocation(
                mode,
                effectiveTargetApplicationVersion,
                ZLinkFrameworkRelocationReason.ShutdownRequested
              )
            );
          }
          if (performance.now() >= deadlineAtMs && this.hasLocalStatefulRelocationWork()) {
            return this.resetBlockedRelocation(
              blockedRelocation(mode, effectiveTargetApplicationVersion, recheckBlocker)
            );
          }
          continue;
        }
        break;
      }
      this.setRuntimeState(ZLinkFrameworkRuntimeState.Relocating);
      const sourceOwner = this.locationOwner.currentRuntime?.currentOwnerToken;
      const drained = await this.routeMeshCoordinator.relocateHost(
        remainingDeadlineMs(),
        stopStartingSignal
      );
      // Host relocation flow §14: once shutdown starts, committed units stay on
      // the target, the host remains Draining, and relocate reports ShutdownRequested.
      if (
        this.isRelocationShutdownRequested(stopStartingSignal) ||
        this.shutdownOperation !== undefined
      ) {
        this.clearRetiringPrepared();
        return this.resetBlockedRelocation(
          blockedRelocation(
            mode,
            effectiveTargetApplicationVersion,
            ZLinkFrameworkRelocationReason.ShutdownRequested
          )
        );
      }
      if (drained.kind === 'forceStopped') {
        // Settled authority on both sides or an expired source owner lease
        // ends the host in Error (spec 30 §13).
        if (drained.error instanceof ServiceRelocationAuthorityError) {
          return this.completeRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.RelocationFailed
            )
          );
        }
        return this.resetBlockedRelocation(
          blockedRelocation(
            mode,
            effectiveTargetApplicationVersion,
            drained.error instanceof ZLinkRelocationStateIncompatibleError
              ? ZLinkFrameworkRelocationReason.StateIncompatible
              : drained.error instanceof ZLinkRelocationDisabledError
                ? ZLinkFrameworkRelocationReason.RelocationDisabled
                : relocationReason(drained.reason)
          )
        );
      }
      // A finished mesh can still lose execution while another mesh drains or
      // while the host publishes its final descriptors. Settle in the same turn.
      if (!this.hasHostRelocationDiscard()) await this.publishHostRelocated();
      if (this.hasHostRelocationDiscard()) {
        const blocked = blockedRelocation(
          mode,
          effectiveTargetApplicationVersion,
          ZLinkFrameworkRelocationReason.RelocationFailed
        );
        const runtime = this.locationOwner.currentRuntime;
        const current = runtime?.currentOwnerToken;
        if (
          (drained.targetCommittedCount ?? 0) > 0 ||
          runtime?.ownerLeaseUsable === false ||
          (sourceOwner !== undefined &&
            (current?.ownerId !== sourceOwner.ownerId ||
              current.leaseGeneration !== sourceOwner.leaseGeneration))
        ) {
          this.clearRetiringPrepared();
          return this.completeRelocation(blocked);
        }
        await this.rollbackRetiring(remainingDeadlineMs());
        return this.resetBlockedRelocation(blocked);
      }
      this.clearRetiringPrepared();
      return this.completeRelocation({
        mode,
        effectiveTargetApplicationVersion,
        outcome: ZLinkFrameworkRelocationOutcome.Relocated,
        reason: ZLinkFrameworkRelocationReason.None
      });
    } catch (error) {
      const shuttingDown =
        this.isRelocationShutdownRequested(stopStartingSignal) ||
        this.shutdownOperation !== undefined;
      const result = blockedRelocation(
        mode,
        effectiveTargetApplicationVersion,
        shuttingDown
          ? ZLinkFrameworkRelocationReason.ShutdownRequested
          : isDeadlineExceededError(error)
            ? ZLinkFrameworkRelocationReason.DeadlineExceeded
            : error instanceof ZLinkRelocationStateIncompatibleError
              ? ZLinkFrameworkRelocationReason.StateIncompatible
              : error instanceof ZLinkRelocationDisabledError
                ? ZLinkFrameworkRelocationReason.RelocationDisabled
                : ZLinkFrameworkRelocationReason.RelocationFailed
      );
      if (shuttingDown) {
        this.clearRetiringPrepared();
        return this.resetBlockedRelocation(result);
      }
      if (error instanceof ZLinkRetiringRollbackError) {
        return await this.failRelocationRollback(result, remainingDeadlineMs(), stopStartingSignal);
      }
      try {
        await this.rollbackRetiring(deadlineMs);
      } catch (rollbackError) {
        if (
          this.isRelocationShutdownRequested(stopStartingSignal) ||
          this.shutdownOperation !== undefined
        ) {
          this.clearRetiringPrepared();
          return this.resetBlockedRelocation(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.ShutdownRequested
            )
          );
        }
        if (rollbackError instanceof ZLinkRetiringRollbackError) {
          return await this.failRelocationRollback(
            blockedRelocation(
              mode,
              effectiveTargetApplicationVersion,
              ZLinkFrameworkRelocationReason.RelocationFailed
            ),
            remainingDeadlineMs(),
            stopStartingSignal
          );
        }
        throw rollbackError;
      }
      if (
        this.isRelocationShutdownRequested(stopStartingSignal) ||
        this.shutdownOperation !== undefined
      ) {
        return this.resetBlockedRelocation(
          blockedRelocation(
            mode,
            effectiveTargetApplicationVersion,
            ZLinkFrameworkRelocationReason.ShutdownRequested
          )
        );
      }
      return this.resetBlockedRelocation(result);
    }
  }

  private hasHostRelocationDiscard(): boolean {
    const spots: Partial<DefaultZLinkSpotManager> | undefined = this.spotManager;
    const actors: Partial<DefaultZLinkActorManager> | undefined = this.actorManager;
    return (
      spots?.hasRelocationDiscard?.() === true ||
      (actors?.snapshotDiscardedDuringRelocation?.().length ?? 0) > 0
    );
  }

  private isRelocationShutdownRequested(stopStartingSignal: AbortSignal): boolean {
    const shutdownRequested = this.shutdownRequested as AbortController | undefined;
    return stopStartingSignal.aborted || shutdownRequested?.signal.aborted === true;
  }

  private clearRetiringPrepared(): void {
    const coordinator = this.routeMeshCoordinator as Partial<ZLinkRouteMeshRuntimeCoordinator>;
    coordinator.clearHostRetiringPrepared?.();
  }

  private async rollbackRetiring(deadlineMs: number): Promise<void> {
    const coordinator = this.routeMeshCoordinator as Partial<ZLinkRouteMeshRuntimeCoordinator>;
    await coordinator.rollbackHostRetire?.(deadlineMs);
  }

  private async failRelocationRollback(
    result: ZLinkFrameworkRelocationResult,
    deadlineMs: number,
    stopStartingSignal: AbortSignal
  ): Promise<ZLinkFrameworkRelocationResult> {
    if (
      this.isRelocationShutdownRequested(stopStartingSignal) ||
      this.shutdownOperation !== undefined
    ) {
      this.clearRetiringPrepared();
      return this.resetBlockedRelocation(
        blockedRelocation(
          result.mode,
          result.effectiveTargetApplicationVersion,
          ZLinkFrameworkRelocationReason.ShutdownRequested
        )
      );
    }
    this.runtimeRelocationResult = result;
    this.relocationDeadline = undefined;
    this.relocationTargetApplicationVersion = undefined;
    this.recordRelocationResult(result);
    this.shutdownOperationStartedAt = performance.now();
    const teardown = this.teardown.operation;
    this.shutdownOperation = this.runShutdown(Math.max(deadlineMs, 2_000), teardown, {
      forcedReason: ZLinkFrameworkTerminationReason.TeardownFailed,
      awaitRelocation: false
    });
    await this.shutdownOperation;
    return result;
  }

  private async runShutdown(
    deadlineMs: number,
    teardown?: Promise<void>,
    options?: {
      forcedReason?: ZLinkFrameworkTerminationReason;
      awaitRelocation?: boolean;
    }
  ): Promise<ZLinkFrameworkTerminationResult> {
    const operation = async (shutdownDeadline: HostShutdownDeadline) => {
      const deadlineAtMs = shutdownDeadline.at;
      const deadline = shutdownDeadline.wallTime;
      const shutdownSignal = shutdownDeadline.controller.signal;
      this.shutdownRequested.abort(new Error('Shutdown requested.'));
      return traceHostShutdown(deadlineAtMs, shutdownSignal, this.telemetryLease, async (step) => {
        let reason: ZLinkFrameworkTerminationReason;
        try {
          let drain: Awaited<ReturnType<ZLinkRouteMeshRuntimeCoordinator['shutdownHost']>> = {
            kind: 'drained'
          };
          this.admission.close();
          const pollingQuiesced = this.spotNodeRuntime?.quiesceLocationAutoConnect();
          try {
            if (this.runtimeState === ZLinkFrameworkRuntimeState.Preparing) {
              this.executionState?.abortController.abort();
            }
            this.setRuntimeState(ZLinkFrameworkRuntimeState.Draining);
            if (teardown === undefined) {
              if (options?.awaitRelocation !== false && this.relocationOperation !== undefined) {
                await step('host.await_relocation', () => this.relocationOperation!.promise!);
              }
              // Seal application admission before the public status reports that the
              // host no longer accepts work. This prevents status polling from racing
              // with the coordinator's synchronous seal step.
              drain = await step('host.route_mesh_drain', () =>
                this.routeMeshCoordinator.shutdownHost(deadline, shutdownSignal)
              );
              if (drain.kind === 'forceStopped') {
                this.shutdownForced = true;
                if (drain.error !== undefined) {
                  this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
                    'host shutdown',
                    drain.error
                  );
                }
              }
            }
          } finally {
            const workers = this.workerPools();
            if (!shutdownSignal.aborted) await Promise.all(workers.map((pool) => pool.drain()));
            if (shutdownSignal.aborted) {
              await Promise.all([
                this.channelRuntime?.waitForHandlers(),
                ...workers.map((pool) => pool.stop()),
                ...[...this.options.registration.spotNodes.keys()].map((meshName) =>
                  this.admission.awaitZero(meshName)
                )
              ]);
              this.locationOwner.currentRuntime?.stopRenewal();
              for (const store of this.ownedStores.values()) store.stopRenewals();
              this.channelRuntime?.closeClientServerReplies();
            }
            this.setRuntimeState(ZLinkFrameworkRuntimeState.Draining);
            await pollingQuiesced;
            await step('host.teardown', () =>
              (teardown ?? this.teardownRuntime(false, shutdownDeadline)).catch(
                async (error: unknown) => {
                  // A failed cleanup gets one more attempt before the result is final.
                  // Only a cleanup that still failed leaves shutdown open to a retry.
                  if (
                    !(await this.teardownRuntime(false, shutdownDeadline).then(
                      () => true,
                      () => false
                    ))
                  ) {
                    this.shutdownOperation = undefined;
                  }
                  throw error;
                }
              )
            );
          }
          reason =
            drain.kind === 'forceStopped'
              ? drain.reason === 'deadline_exceeded'
                ? ZLinkFrameworkTerminationReason.DeadlineExceeded
                : ZLinkFrameworkTerminationReason.TeardownFailed
              : ZLinkFrameworkTerminationReason.None;
        } catch (error) {
          reason = isDeadlineExceededError(error)
            ? ZLinkFrameworkTerminationReason.DeadlineExceeded
            : ZLinkFrameworkTerminationReason.TeardownFailed;
        }
        if (options?.forcedReason !== undefined) {
          reason = options.forcedReason;
        } else if (this.hasStoreHandoff()) {
          reason = ZLinkFrameworkTerminationReason.TeardownFailed;
        } else if (shutdownSignal.aborted || performance.now() >= deadlineAtMs) {
          reason = ZLinkFrameworkTerminationReason.DeadlineExceeded;
        }
        return this.completeTermination({
          outcome:
            reason === ZLinkFrameworkTerminationReason.None
              ? ZLinkFrameworkTerminationOutcome.Stopped
              : ZLinkFrameworkTerminationOutcome.ForceStopped,
          reason
        });
      });
    };
    return await this.runWithShutdownDeadline(
      deadlineMs,
      operation,
      this.shutdownOperationStartedAt
    );
  }

  private workerPools() {
    const pools = new Set<import('../workers').ZLinkWorkerRuntime>();
    if (this.spotManager?.workerRuntime !== undefined) pools.add(this.spotManager.workerRuntime);
    for (const entry of this.spotNodeRuntime?.entryActivations.values() ?? [])
      pools.add(entry.workerRuntime);
    return [...pools];
  }

  private runningApplication(): RunningApplication[] {
    const items: RunningApplication[] = [];
    this.channelRuntime?.collectRunning(items);
    this.streamRuntime?.collectRunning(items);
    for (const pool of this.workerPools()) pool.collectRunning(items);
    for (const meshName of this.options.registration.spotNodes.keys()) {
      for (const activation of this.spotManager?.relocationActivations(meshName) ?? [])
        activation.serialExecutor.collectRunning(items, activation.spot.constructor.name);
      const entry = this.spotNodeRuntime?.entryActivations.get(meshName);
      if (entry !== undefined)
        entry.spotSerialExecutor.collectRunning(items, entry.entrySpot.constructor.name);
    }
    return items;
  }

  private async runWithShutdownDeadline<T>(
    deadlineMs: number,
    operation: (deadline: HostShutdownDeadline) => Promise<T>,
    shutdownStartedAt?: number
  ): Promise<T> {
    const current = this.shutdownDeadline;
    if (current !== undefined && shutdownStartedAt === undefined) {
      return await operation(current);
    }
    // An explicit shutdown can join teardown already started by stop(). Keep its
    // signal for the work in flight, and give the shutdown admission the timer.
    const deadline = current?.controller ?? new AbortController();
    current?.timer.cancel();
    const at = (shutdownStartedAt ?? performance.now()) + deadlineMs;
    const wallTime = new Date(Date.now() + Math.max(0, Math.ceil(at - performance.now())));
    const observation = new ShutdownObservation(
      () => this.runningApplication(),
      (running) =>
        logDiagnostic(this.telemetryLease, 'warn', 'host', 'shutdown_pending', {
          detail: { running }
        })
    );
    const timer = scheduleDeadlineAt(() => {
      const reason = createDeadlineExceededError('Shutdown deadline exceeded.');
      this.locationOwner.currentRuntime?.limitToRenewal();
      for (const store of this.ownedStores.values()) store.expire(reason);
      this.channelRuntime?.expireApplication();
      for (const drain of this.instanceReadyDrains.values()) drain.expire(reason);
      deadline.abort(reason);
      const shutdownError = new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.ShuttingDown,
        'Host is shutting down.'
      );
      for (const meshName of this.options.registration.spotNodes.keys()) {
        for (const activation of this.spotManager?.relocationActivations(meshName) ?? [])
          activation.serialExecutor.discardPendingApplication(shutdownError);
        this.spotNodeRuntime?.entryActivations
          .get(meshName)
          ?.spotSerialExecutor.discardPendingApplication(shutdownError);
      }
      for (const pool of this.workerPools()) void pool.stop();
      observation.start();
      this.requests.close(
        new ZLinkFrameworkException(ZLinkFrameworkErrorKind.ShuttingDown, 'Host stopped.')
      );
    }, at);
    const owned: HostShutdownDeadline = {
      controller: deadline,
      signal: deadline.signal,
      at,
      wallTime,
      timer
    };
    this.shutdownDeadline = owned;
    try {
      return await operation(owned);
    } finally {
      observation.stop();
      timer.cancel();
      if (this.shutdownDeadline === owned) {
        this.shutdownDeadline = undefined;
      }
    }
  }

  private resetBlockedRelocation(
    result: ZLinkFrameworkRelocationResult
  ): ZLinkFrameworkRelocationResult {
    this.recordRelocationResult(result);
    const shutdownRequested = this.shutdownRequested as AbortController | undefined;
    const shuttingDown =
      shutdownRequested?.signal.aborted === true || this.shutdownOperation !== undefined;
    if (!shuttingDown && this.runtimeState === ZLinkFrameworkRuntimeState.Relocating) {
      this.setRuntimeState(ZLinkFrameworkRuntimeState.Serving);
    }
    if (
      !shuttingDown &&
      this.runtimeState !== ZLinkFrameworkRuntimeState.Draining &&
      this.runtimeState !== ZLinkFrameworkRuntimeState.Relocated &&
      this.runtimeState !== ZLinkFrameworkRuntimeState.Stopped
    ) {
      (this.admission as ZLinkRuntimeAdmissionGate | undefined)?.openMembershipAdmission();
    }
    this.relocationDeadline = undefined;
    this.relocationTargetApplicationVersion = undefined;
    this.relocationOperationStartedAt = undefined;
    return result;
  }

  private completeRelocation(
    result: ZLinkFrameworkRelocationResult
  ): ZLinkFrameworkRelocationResult {
    this.runtimeRelocationResult = result;
    this.relocationDeadline = undefined;
    this.recordRelocationResult(result);
    this.setRuntimeState(
      result.outcome === ZLinkFrameworkRelocationOutcome.Relocated
        ? ZLinkFrameworkRuntimeState.Relocated
        : ZLinkFrameworkRuntimeState.Error
    );
    return result;
  }

  private recordRelocationResult(result: ZLinkFrameworkRelocationResult): void {
    if (this.relocationOperationStartedAt !== undefined) {
      this.metrics.duration(
        METRIC_NAMES.HostRelocationDuration,
        Math.max(0, performance.now() - this.relocationOperationStartedAt) /
          MILLISECONDS_PER_SECOND,
        {
          mode: relocationModeMetricName(result.mode),
          outcome:
            result.outcome === ZLinkFrameworkRelocationOutcome.Relocated ? 'relocated' : 'blocked'
        }
      );
    }
    if (result.outcome === ZLinkFrameworkRelocationOutcome.Blocked) {
      this.metrics.count(METRIC_NAMES.HostRelocationBlocked, 1, {
        mode: relocationModeMetricName(result.mode),
        reason: relocationReasonMetricName(result.reason)
      });
    }
    void this.runtimeEventPublisher.publish({
      sourceName: 'zlink.runtime.host',
      timestamp: new Date(),
      identifier: 'zlink.runtime.host.relocation_changed',
      mode: result.mode,
      effectiveTargetApplicationVersion: result.effectiveTargetApplicationVersion,
      outcome: result.outcome,
      reason: result.reason
    });
  }

  private completeTermination(
    result: ZLinkFrameworkTerminationResult
  ): ZLinkFrameworkTerminationResult {
    this.runtimeTerminationResult = result;
    this.shutdownDeadline?.timer.cancel();
    this.shutdownDeadline = undefined;
    if (this.shutdownOperationStartedAt !== undefined) {
      this.metrics.duration(
        METRIC_NAMES.HostShutdownDuration,
        Math.max(0, performance.now() - this.shutdownOperationStartedAt) / MILLISECONDS_PER_SECOND,
        {
          outcome:
            result.outcome === ZLinkFrameworkTerminationOutcome.Stopped
              ? 'stopped'
              : 'force_stopped'
        }
      );
    }
    if (result.outcome === ZLinkFrameworkTerminationOutcome.ForceStopped) {
      this.metrics.count(METRIC_NAMES.HostShutdownForced, 1, {
        reason: terminationReasonMetricName(result.reason)
      });
    }
    void this.runtimeEventPublisher.publish({
      sourceName: 'zlink.runtime.host',
      timestamp: new Date(),
      identifier: 'zlink.runtime.host.termination_changed',
      outcome: result.outcome,
      reason: result.reason
    });
    this.setRuntimeState(ZLinkFrameworkRuntimeState.Stopped);
    return result;
  }

  /** Aborts when this start of the host leaves Serving. Ends calls that have not been submitted. */
  get outboundDrainingSignal(): AbortSignal {
    return this.outboundDraining.signal;
  }

  private setRuntimeState(state: ZLinkFrameworkRuntimeState): void {
    if (this.runtimeState === state) return;
    if (state === ZLinkFrameworkRuntimeState.Draining) {
      if (!this.outboundDraining.signal.aborted) {
        this.outboundDraining.abort(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'Host is draining outbound calls.'
          )
        );
      }
      this.serviceRelocation.stopCommittedCleanup();
    }
    this.runtimeState = state;
    this.notifyTopologyHostStateChanged();
    this.publishCurrentRuntimeStatus();
  }

  private publishCurrentRuntimeStatus(): ZLinkFrameworkRuntimeStatus {
    const current = this.buildRuntimeStatus();
    if (this.runtimeStatus !== undefined && isDeepStrictEqual(this.runtimeStatus, current)) {
      return this.runtimeStatus;
    }
    const status = {
      ...current,
      sequence: (this.runtimeStatus?.sequence ?? 0n) + 1n,
      observedAt: new Date()
    };
    this.runtimeStatus = status;
    for (const observer of this.runtimeObservers) {
      this.publishRuntimeStatus(observer, status);
    }
    return status;
  }

  private publishRuntimeStatus(
    observer: RuntimeEventQueue<ZLinkFrameworkRuntimeStatus>,
    status: ZLinkFrameworkRuntimeStatus
  ): void {
    if (runtimeObservationIsTerminal(status.state)) {
      observer.complete(status, this.runtimeObservationSource);
    } else {
      observer.push(status, this.runtimeObservationSource);
    }
  }

  private notifyTopologyHostStateChanged(): void {
    const callbacks = [
      () => this.routeMeshCoordinator.hostStateChanged(),
      () => (this.clientServerRuntime as ZLinkClientServerRuntimeProjection).hostStateChanged(),
      () => (this.fanoutRuntime as ZLinkFanoutRuntimeProjection).hostStateChanged()
    ];
    for (const callback of callbacks) {
      try {
        callback();
      } catch (error) {
        try {
          this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
            'topology lifecycle observation',
            error
          );
        } catch {
          // Monitoring must not change the host lifecycle result.
        }
      }
    }
  }

  private stopTopologyObservers(): void {
    const callbacks = [
      () => this.routeMeshCoordinator.stopObservers(),
      () => (this.clientServerRuntime as ZLinkClientServerRuntimeProjection).stopObservers(),
      () => (this.fanoutRuntime as ZLinkFanoutRuntimeProjection).stopObservers()
    ];
    for (const callback of callbacks) {
      try {
        callback();
      } catch (error) {
        try {
          this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
            'topology observer shutdown',
            error
          );
        } catch {
          // Monitoring must not change the host lifecycle result.
        }
      }
    }
  }

  private publishActorHandoffEvent(event: {
    readonly marker: string;
    readonly actorId: string;
    readonly index?: number;
    readonly requestSeq?: string;
    readonly flags?: number;
  }): void {
    void this.runtimeEventPublisher.publish({
      sourceName: 'zlink.framework.actor-handoff',
      timestamp: new Date(),
      ...event
    });
  }

  get locationRuntimeQuery(): ZLinkLocationRuntimeQuery | undefined {
    return this.ensureLocationRuntime();
  }

  /**
   * Runtime toggle (ZLinkMessageFlowControl): flip the shared live-mode cell so every
   * surface starts/stops tracing without a restart. Do not call this synchronous
   * bridge from a framework execution context such as a handler or callback; use
   * setMessageFlowModeAsync there.
   */
  setMessageFlowMode(mode: ZLinkMessageFlowLogMode): void {
    void this.setMessageFlowModeAsync(mode);
  }

  setMessageFlowModeAsync(mode: ZLinkMessageFlowLogMode): Promise<void> {
    this.messageFlowModeCell.mode = requireMessageFlowLogMode(mode);
    return Promise.resolve();
  }

  messageFlowMode(): ZLinkMessageFlowLogMode {
    return this.messageFlowModeCell.mode;
  }

  get context(): ZLinkBackendContext | undefined {
    return this.executionState?.context as ZLinkBackendContext | undefined;
  }

  get taskRunner(): ZLinkFrameworkExecutionState['taskRunner'] | undefined {
    return this.executionState?.taskRunner;
  }

  get errorSink(): ZLinkFrameworkExecutionState['errorSink'] | undefined {
    return this.executionState?.errorSink;
  }

  async start(): Promise<void> {
    await this.runLifecycle(() => this.startCore());
  }

  private async startCore(): Promise<void> {
    if (this.executionState !== undefined) {
      if (this.teardown.started) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.ShuttingDown,
          'Host cleanup must complete before restarting.'
        );
      }
      return;
    }

    // Nest invokes start after provider instances are ready; options can be created earlier.
    this.actorTransportDeliveryGate = this.options.providerResolver?.get?.(
      ZLINK_INTERNAL_ACTOR_TRANSPORT_DELIVERY_GATE as unknown as Type<ZLinkInternalActorTransportDeliveryGate>
    );
    this.teardown = new RuntimeDisposal();
    this.shutdownOperation = undefined;
    this.shutdownForced = false;
    this.shutdownOperationStartedAt = undefined;
    this.shutdownRequested = new AbortController();
    this.instanceReadyDrains.clear();
    this.outboundDraining = new AbortController();
    messageFlowDelivery();
    const previousLease = this.telemetryLease;
    this.telemetryLease = renewTelemetryLease(previousLease);
    if (this.telemetryLease !== previousLease) {
      this.dispatchErrorReporters = new WeakMap();
      this.cachedDiagnosticsContext = undefined;
    }

    this.setRuntimeState(ZLinkFrameworkRuntimeState.Preparing);
    this.lifecycleSink?.push('framework:start');
    const listenerRecords = new ZLinkListenerRecords();
    this.listenerRecords = listenerRecords;
    const channelAdapter = this.backendAdapterFactory.createChannelAdapter();
    const context = channelAdapter.createContext();
    const coreHwm = this.options.registration.coreHwm;
    if (coreHwm !== undefined) {
      context.configureCoreHwm(coreHwm);
    }
    this.applicationJobQueue.configureJobMemoryLimit(
      coreHwm?.memoryLimitBytes ?? context.getCoreHwmBudgetSnapshot().resolvedMemoryLimitBytes
    );
    let channelRuntime: ZLinkChannelRuntimeManager | undefined;
    let spotNodeRuntime: ZLinkSpotNodeRuntimeManager | undefined;
    let streamRuntime: ZLinkStreamRuntimeManager | undefined;
    let startedLocationRuntime: ZLinkLocationRuntime | undefined;
    try {
      this.executionState = new ZLinkFrameworkExecutionState(context);
      // Seed the shared live-mode cell from the configured mode (default errorsOnly).
      this.messageFlowModeCell.mode =
        this.options.registration.dispatch?.diagnostics.messageFlow ?? 'errors';
      const dispatchErrors = this.createDispatchErrorReporter(this.executionState.errorSink);
      channelRuntime = new ZLinkChannelRuntimeManager(
        this.options.registration,
        channelAdapter,
        context,
        this.options.providerResolver,
        { ...this.createChannelRuntimeOptions(), listenerRecords, requests: this.requests }
      );
      this.channelRuntime = channelRuntime;
      channelRuntime.prepareMeshDispatch(this.executionState.taskRunner);
      spotNodeRuntime = new ZLinkSpotNodeRuntimeManager({
        diagnosticLease: this.telemetryLease,
        shutdownSignal: () => this.shutdownDeadline?.controller.signal,
        requests: this.requests,
        ...this.createSpotNodeRuntimeOptions(context, dispatchErrors),
        listenerRecords
      });
      await spotNodeRuntime.start();
      this.spotNodeRuntime = spotNodeRuntime;
      this.registerUserSpotHandlers?.(spotNodeRuntime);
      channelRuntime.bindRouteMeshRouters();
      // Start bound receivers before publishing Serving descriptors. A
      // discovered ClientServer endpoint must already be able to dispatch.
      this.executionState.listenerTasks.push(
        ...channelRuntime.start(this.executionState.taskRunner)
      );
      const locationRuntime = await this.locationOwner.startForRuntime(
        this.meshRouters.primaryMeshName(),
        spotNodeRuntime,
        channelRuntime,
        this.executionState.abortController.signal,
        () => this.shutdownDeadline!.controller.signal
      );
      startedLocationRuntime = locationRuntime;
      const locationStore = this.locationOwner.currentStores?.locationStore;
      let preparingPublicationConfirmed = locationStore === undefined;
      if (locationStore !== undefined && locationRuntime?.ownerLeaseUsable !== false) {
        preparingPublicationConfirmed = await this.publishOrStayPreparing(
          locationRuntime,
          async (publishSignal) => {
            await spotNodeRuntime!.startLocationAutoConnect(publishSignal);
            await channelRuntime!.startLocationAutoConnect(publishSignal);
            await spotNodeRuntime!.publishMeshNodeState(
              ZLinkFrameworkRuntimeState.Preparing,
              publishSignal
            );
          }
        );
      }
      streamRuntime = new ZLinkStreamRuntimeManager({
        diagnosticLease: this.telemetryLease,
        listenerRecords,
        registration: this.options.registration,
        backendAdapterFactory: this.backendAdapterFactory,
        context,
        bindingRuntime: this.streamBindingRuntime,
        providerResolver: this.options.providerResolver,
        dispatchErrors,
        metrics: this.metrics,
        applicationJobQueue: this.applicationJobQueue,
        admissionQueueRuntime:
          this.admissionTickets === undefined
            ? undefined
            : {
                tickets: this.admissionTickets,
                transport: this.spotAddressTransport,
                local: (meshName) => {
                  const status = spotNodeRuntime?.meshNode(meshName)?.status();
                  if (status?.routingId == null) return undefined;
                  const nodeRid = Buffer.from(encodeRoutingIdStorageHex(status.routingId), 'hex');
                  return {
                    nodeRid: nodeRid.toString('base64url'),
                    nodeLifecycleGeneration: String(status.lifecycleGeneration)
                  };
                },
                owner: () => {
                  const runtime = this.locationOwner.currentRuntime;
                  const token =
                    runtime?.ownerLeaseUsable === true ? runtime.currentOwnerToken : undefined;
                  return token === undefined
                    ? undefined
                    : {
                        ownerId: token.ownerId,
                        leaseGeneration: String(token.leaseGeneration)
                      };
                },
                error: (error) =>
                  this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
                    'STREAM admission queue',
                    error
                  )
              },
        acceptNewSession: (meshName) =>
          meshName === undefined ? this.admission.acceptsNewWork : this.admission.accepts(meshName),
        primaryMeshName: this.meshRouters.primaryMeshName(),
        nativeMeshNodeForName: (meshName) => spotNodeRuntime?.meshNode(meshName),
        meshCompletionsForName: (meshName) => spotNodeRuntime?.meshCompletionTable(meshName)
      });
      streamRuntime.start();
      this.streamRuntime = streamRuntime;
      // Location runtime §5: a host without an owner lease stays Preparing;
      // owner lease recovery enters Serving once it publishes descriptors.
      if (
        preparingPublicationConfirmed &&
        (locationRuntime === undefined || locationRuntime.ownerLeaseUsable)
      ) {
        await this.publishOrStayPreparing(locationRuntime, (publishSignal) =>
          this.enterServing(spotNodeRuntime!, publishSignal)
        );
      }
      if (locationRuntime !== undefined) {
        locationRuntime.addOwnerLeaseRenewedHandler(() => {
          this.serviceRelocation.retryCommittedCleanup();
        });
        locationRuntime.addOwnerLeaseRenewalFailedHandler(() => {
          if (!locationRuntime.ownerLeaseUsable) this.serviceRelocation.retryCommittedCleanup();
        });
        this.installOwnerLeaseRecoveryPublication(locationRuntime, spotNodeRuntime, channelRuntime);
      }
      this.lifecycleSink?.push('framework:started');
    } catch (error) {
      if (this.shutdownDeadline !== undefined && isAbortError(error)) throw error;
      try {
        await this.runWithShutdownDeadline(DEFAULT_HOST_CONTROL_TIMEOUT_MS, async (deadline) =>
          rollbackRuntimeStart({
            context: this.executionState ?? context,
            startedLocationRuntime: startedLocationRuntime ?? this.locationOwner.currentRuntime,
            shutdownSignal: deadline.controller.signal,
            streamRuntime,
            spotNodeRuntime,
            channelRuntime,
            ownedStores: this.ownedStores
          })
        );
      } catch (cleanupError) {
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          'framework start rollback',
          cleanupError
        );
        throw new AggregateError([error, cleanupError], 'Framework start and rollback failed.');
      }
      this.executionState = undefined;
      this.channelRuntime = undefined;
      this.spotNodeRuntime = undefined;
      this.streamRuntime = undefined;
      this.statefulAuthorityRoutes = undefined;
      this.removeOwnerLeaseRecoveryPublication();
      this.locationOwner.clearForStop();
      this.cachedLocationSpotRouteResolver = undefined;
      throw error;
    }
  }

  async stop(): Promise<void> {
    if (this.shutdownOperation !== undefined) {
      await this.shutdownOperation;
    } else {
      this.setRuntimeState(ZLinkFrameworkRuntimeState.Draining);
      await this.teardownRuntime(true);
    }
    this.setRuntimeState(ZLinkFrameworkRuntimeState.Stopped);
  }

  private teardownRuntime(
    directStop = false,
    inheritedDeadline?: HostShutdownDeadline
  ): Promise<void> {
    return this.teardown.run(async () => {
      this.requests.close(
        new ZLinkFrameworkException(ZLinkFrameworkErrorKind.ShuttingDown, 'Host stopped.')
      );
      try {
        if (inheritedDeadline !== undefined) {
          await this.runLifecycle(() => this.stopCore(inheritedDeadline));
        } else {
          await this.runWithShutdownDeadline(DEFAULT_HOST_CONTROL_TIMEOUT_MS, async (deadline) =>
            this.runLifecycle(() => this.stopCore(deadline))
          );
        }
      } finally {
        if (directStop && this.shutdownOperation === undefined && this.hasStoreHandoff()) {
          this.completeTermination({
            outcome: ZLinkFrameworkTerminationOutcome.ForceStopped,
            reason: ZLinkFrameworkTerminationReason.TeardownFailed
          });
        }
        retireTelemetryLease(this.telemetryLease);
      }
    });
  }

  private hasStoreHandoff(): boolean {
    return [...this.ownedStores.values()].some((store) => store.handedOff);
  }

  runtimeMetricMeshSnapshots(): readonly ZLinkRuntimeMetricMeshSnapshot[] {
    const snapshots: ZLinkRuntimeMetricMeshSnapshot[] = [];
    for (const [meshName, options] of this.options.registration.spotNodes) {
      let status;
      try {
        status = this.routeMeshCoordinator.snapshot(meshName);
      } catch {
        continue;
      }
      const descriptor = this.spotNodeRuntime?.meshNodeDescriptor(meshName);
      const hasManual =
        (options.router?.manualConnections?.length ?? 0) > 0 ||
        (options.router?.manualPeerConnections?.length ?? 0) > 0 ||
        (options.pubSub?.manualConnections?.length ?? 0) > 0;
      const hasDiscovery = hasConfiguredLocationStore(this.options.registration);
      const source =
        hasManual && hasDiscovery ? 'manual_and_redis' : hasManual ? 'manual' : 'redis';
      const capacity =
        descriptor === undefined
          ? undefined
          : this.locationOwner.currentStores?.locationStore.confirmedCapacity?.(
              { meshName, rid: descriptor.rid },
              descriptor.populationCapacity
            );
      snapshots.push({
        meshName,
        source,
        configuredPeers: status.peers.length,
        connectedPeers: status.peers.filter((peer) => peer.state !== ZLinkPeerState.NotConnected)
          .length,
        readyPeers: status.readyPeerCount,
        channels: status.channels.map((channel) => ({
          channelName: channel.channelName,
          readyMembers: channel.readyTargetCount
        })),
        actorCapacity: capacity?.actors,
        spotCapacity: capacity?.spots,
        spotTypeCapacities: (capacity?.spotTypes ?? []).map((capacity) => ({
          spotKind: capacity.objectKind === 'instance_spot' ? 'instance' : 'user',
          stableType: capacity.stableType,
          active: capacity.active,
          reserved: capacity.reserved,
          limit: capacity.limit
        })),
        activation: this.activationAdmission.current(meshName),
        instanceSpots: []
      });
    }
    return snapshots;
  }

  private streamLingerDeadline(
    shutdownDeadline = this.shutdownDeadline
  ): { readonly wallTime: Date; readonly signal: AbortSignal } | undefined {
    return this.shutdownOperation === undefined || shutdownDeadline === undefined
      ? undefined
      : {
          wallTime: shutdownDeadline.wallTime,
          signal: shutdownDeadline.controller.signal
        };
  }

  private async stopCore(shutdownDeadline?: HostShutdownDeadline): Promise<void> {
    const state = this.executionState;
    if (state === undefined) {
      return;
    }
    const activeDeadline = this.shutdownDeadline ?? shutdownDeadline!;
    this.shutdownRequested.abort(new Error('Shutdown requested.'));
    for (const drain of this.instanceReadyDrains.values()) drain.expire();
    await Promise.all([...this.instanceReadyDrains.values()].map((drain) => drain.drain()));
    this.channelRuntime?.markClientServerStopped();
    state.abortController.abort();

    const channelRuntime = this.channelRuntime;
    const spotNodeRuntime = this.spotNodeRuntime;
    const streamRuntime = this.streamRuntime;
    this.stopTopologyObservers();
    this.removeOwnerLeaseRecoveryPublication();
    const locationSnapshot = this.locationOwner.clearForStop();
    this.lifecycleSink?.push('framework:stop');
    await stopRuntimeParts({
      state,
      locationSnapshot,
      cleanupDeadline: activeDeadline,
      listenerLingerDeadline: this.shutdownForced
        ? undefined
        : this.streamLingerDeadline(activeDeadline),
      routerLingerDeadline:
        this.shutdownOperation !== undefined &&
        !this.shutdownForced &&
        !activeDeadline.controller.signal.aborted
          ? activeDeadline
          : undefined,
      shutdownSignal: activeDeadline.controller.signal,
      streamRuntime,
      spotNodeRuntime,
      channelRuntime,
      serviceRelocation: this.serviceRelocation,
      ownedStores: this.ownedStores
    });
    this.executionState = undefined;
    this.channelRuntime = undefined;
    this.spotNodeRuntime = undefined;
    this.streamRuntime = undefined;
    this.statefulAuthorityRoutes = undefined;
    this.cachedLocationSpotRouteResolver = undefined;
    this.listenerRecords.clear();
    this.lifecycleSink?.push('framework:stopped');
  }

  installOwnerLeaseRecoveryPublication(
    runtime: ZLinkLocationRuntime,
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager,
    channelRuntime: ZLinkChannelRuntimeManager
  ): void {
    let recoveryOperation: Promise<void> | undefined;
    const handler: Parameters<ZLinkLocationRuntime['setOwnerLeaseRecoveryPublication']>[0] = (
      _renewal,
      wasOwnerLeaseUsable
    ) => {
      if (runtime.ownerLeaseUsable === false) return;
      if (
        wasOwnerLeaseUsable &&
        !runtime.ownerLeaseRecoveryRequired &&
        this.runtimeState !== ZLinkFrameworkRuntimeState.Preparing
      )
        return;
      if (recoveryOperation !== undefined) return;
      recoveryOperation = this.resumeOwnerLeaseOwnedWork(runtime, spotNodeRuntime, channelRuntime)
        .catch((error) => {
          runtime.closeOwnerLeaseAdmission(error);
          this.runtimeOrPreStartErrorSink.reportRuntimeTaskException('owner lease recovery', error);
          if (error instanceof ZLinkMeshNodeDescriptorConflictException) {
            this.setRuntimeState(ZLinkFrameworkRuntimeState.Error);
            return Promise.resolve()
              .then(() => this.shutdown())
              .then(() => undefined)
              .catch((cleanupError) => {
                this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
                  'owner lease recovery cleanup',
                  cleanupError
                );
              });
          }
        })
        .finally(() => {
          recoveryOperation = undefined;
        });
    };
    this.ownerLeaseRecoveryRuntime = runtime;
    runtime.setOwnerLeaseRecoveryPublication(handler);
  }

  async resumeOwnerLeaseOwnedWork(
    runtime: ZLinkLocationRuntime,
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager,
    channelRuntime: ZLinkChannelRuntimeManager
  ): Promise<void> {
    if (runtime.ownerLeaseUsable === false) return;
    const owner = runtime.currentOwnerToken;
    if (owner === undefined) return;
    await this.publishOrStayPreparing(runtime, async (signal) => {
      await spotNodeRuntime.publishMeshNodeState(this.runtimeState, signal);
      if (!runtime.ownerLeaseUsable || runtime.currentOwnerToken !== owner) return;
      runtime.confirmOwnerPublication(owner);
      await spotNodeRuntime.startLocationAutoConnect(signal);
      await channelRuntime.startLocationAutoConnect(signal);
      await channelRuntime.reclaimLocationOwnerRows(signal);
      await this.locationOwner.currentLifecycle?.reclaimOwnerRows(undefined, signal);
      if (this.runtimeState === ZLinkFrameworkRuntimeState.Preparing) {
        await this.enterServing(spotNodeRuntime, signal);
      }
    });
  }

  // The one transition from Preparing to Serving: the host publishes its
  // Serving descriptors first, then takes new application work.
  async enterServing(
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager,
    signal: AbortSignal | undefined
  ): Promise<void> {
    const store = this.locationOwner.currentStores?.locationStore;
    if (store !== undefined) {
      await this.startStatefulAuthority(store, spotNodeRuntime, signal);
    }
    await spotNodeRuntime.publishMeshNodeState(ZLinkFrameworkRuntimeState.Serving, signal);
    this.routeMeshCoordinator.markServing();
    this.setRuntimeState(ZLinkFrameworkRuntimeState.Serving);
  }

  // Location runtime §5: a startup publication the Store does not confirm (a
  // provider error, or no answer within the renew timeout) leaves the host in
  // Preparing. The owner lease renewal handler retries publication while the
  // host stays Preparing; only a settled rejection fails startup. A fixed RID
  // claim inside its MeshNode §3.3 release wait is the normal first start and
  // restart, so only an unconfirmed publication is reported as a task failure.
  private async publishOrStayPreparing(
    runtime: ZLinkLocationRuntime | undefined,
    publish: (signal: AbortSignal | undefined) => Promise<void>
  ): Promise<boolean> {
    const signal = this.executionState?.abortController.signal;
    try {
      await publish(signal);
      return true;
    } catch (error) {
      if (runtime === undefined) throw error;
      if (error instanceof ZLinkOwnerLeaseReleaseDelayPendingError) return false;
      if (!(error instanceof ZLinkDescriptorPublicationUnconfirmedError)) throw error;
      this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
        'startup descriptor publication',
        error
      );
      return false;
    }
  }

  async startStatefulAuthority(
    locationStore: import('../locations/domain-store-contract').ZLinkDomainLocationStore,
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager,
    signal: AbortSignal | undefined
  ): Promise<void> {
    if (this.statefulAuthorityRoutes !== undefined || !this.requiresStatefulAuthorityRuntime()) {
      return;
    }
    this.installLocationBackedAuthorities(locationStore, spotNodeRuntime);
    const routes = this.createStatefulAuthorityRoutes(locationStore, spotNodeRuntime);
    await routes.start(signal);
    this.statefulAuthorityRoutes = routes;
  }

  private createStatefulAuthorityRoutes(
    locationStore: import('../locations/domain-store-contract').ZLinkDomainLocationStore,
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager
  ): ZLinkStatefulAuthorityRouteRuntime {
    return new ZLinkStatefulAuthorityRouteRuntime({
      store: locationStore,
      creationStore: locationStore,
      meshNodes: spotNodeRuntime.meshNodesByName,
      pageSize: ZLINK_PROVIDER_MAX_PAGE_SIZE,
      reportError: (error) =>
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          'stateful authority startup recovery',
          error
        )
    });
  }

  private withAdmissionQueueFactory(
    registration: ZLinkFrameworkRegistration
  ): ZLinkFrameworkRegistration {
    const route = registration.admissionQueueRoute;
    if (route === undefined) return registration;
    const mesh = registration.spotNodes.get(route.meshName)!;
    const role = resolveSpotNodeObjectRole(mesh);
    if (role === 'none') {
      throw new ZLinkConfigurationException(
        'The admission queue RouteMesh requires an Object role.'
      );
    }
    if (!hasConfiguredLocationStore(registration)) {
      throw new ZLinkConfigurationException(
        'The admission queue RouteMesh requires a Location Store.'
      );
    }
    if (
      Object.hasOwn(mesh.instanceSpotFactories ?? {}, admissionQueueSpotType) ||
      Object.hasOwn(mesh.instanceSpotFactoryRegistrations ?? {}, admissionQueueSpotType)
    ) {
      throw new ZLinkConfigurationException('The admission queue Instance Spot type is reserved.');
    }
    if (role === 'client') return registration;

    const stream = registration.streamNodes.values().next().value!;
    const spotNodes = new Map(registration.spotNodes);
    const implementation = admissionQueueInstanceFactory(
      this.admissionTickets!,
      stream.admissionGlobalLimit,
      async (owner, signal) => {
        const tracker = this.locationOwner.currentLeaseTracker;
        if (tracker === undefined)
          throw new Error('Admission queue owner lease tracker is unavailable.');
        return await tracker.isOwnerTokenLive(owner, signal);
      }
    );
    spotNodes.set(route.meshName, {
      ...mesh,
      objectRole: role,
      instanceSpotFactories: {
        ...mesh.instanceSpotFactories,
        [admissionQueueSpotType]: implementation
      },
      instanceSpotFactoryRegistrations: {
        ...mesh.instanceSpotFactoryRegistrations,
        [admissionQueueSpotType]: { implementation, relocation: { kind: 'recreate' } }
      }
    });
    return { ...registration, spotNodes };
  }

  private requiresStatefulAuthorityRuntime(): boolean {
    for (const options of this.options.registration.spotNodes.values()) {
      if (
        Object.keys(options.spotFactoryRegistrations ?? {}).length > 0 ||
        Object.keys(options.instanceSpotFactoryRegistrations ?? {}).length > 0 ||
        Object.keys(options.actorFactoryRegistrations ?? {}).length > 0
      ) {
        return true;
      }
    }
    return false;
  }

  private installLocationBackedAuthorities(
    locationStore: import('../locations/domain-store-contract').ZLinkDomainLocationStore,
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager
  ): void {
    for (const [meshName, node] of spotNodeRuntime.meshNodesByName) {
      const activationNode = node as typeof node & {
        registerAsyncInstanceActivationAuthority?: (
          authority: ServiceAsyncInstanceActivationAuthority
        ) => void;
        registerInstanceApplicationLifecycle?: (
          lifecycle: ServiceInstanceApplicationLifecycle
        ) => void;
      };
      const spotManager = this.spotManager;
      if (spotManager !== undefined) {
        this.registerInstanceApplicationLifecycle(meshName, activationNode, spotManager);
      }
      const readyDrain = new InstanceReadyDrain();
      this.instanceReadyDrains.set(meshName, readyDrain);
      const authority = new ZLinkInstanceActivationAuthority({
        readyDrain,
        subscribeLeaseEnded: (onEnded) =>
          this.locationOwner.currentRuntime?.onOwnerLeaseEnded(onEnded) ?? (() => undefined),
        ownerAdmissionOpen: () => this.ownerAdmissionOpen(),
        shutdownSignal: this.shutdownRequested.signal,
        store: locationStore,
        meshName,
        owner: () => this.locationOwner.currentRuntime?.currentOwnerToken,
        metrics: this.metrics,
        onReady: (target, route, ready) => {
          const activation = spotManager?.activations.activationForClose(
            meshName,
            target.targetSpotId
          );
          this.locationOwner.currentLifecycle?.trackInstanceSpot({
            meshName,
            spotId: target.targetSpotId,
            stableType: target.stableType,
            nodeRid: route.targetNodeRid,
            nodeGeneration: route.targetNodeGeneration,
            objectGeneration: route.objectGeneration,
            authorityOwnerGeneration: route.authorityOwnerGeneration,
            ownerId: route.ownerId,
            ownerLeaseGeneration: route.leaseGeneration,
            storeVersion: route.storeVersion,
            authority: ready,
            executionOwner: activation === undefined ? undefined : new WeakRef(activation.spot),
            deactivate: async () => {
              await spotManager?.close(meshName, target.targetSpotId as never);
            }
          });
        }
      });
      activationNode.registerAsyncInstanceActivationAuthority?.(authority);
      this.locationOwner.currentRuntime?.addOwnerLeaseRenewedHandler(() => {
        const settling = authority.settleReservations();
        if (settling !== undefined) {
          this.detachedTaskRunner().runDetached(
            'Release of unanswered Instance Spot reservations',
            () => settling
          );
        }
      });
    }
  }

  removeOwnerLeaseRecoveryPublication(): void {
    this.ownerLeaseRecoveryRuntime?.setOwnerLeaseRecoveryPublication();
    this.ownerLeaseRecoveryRuntime = undefined;
  }

  private ownerAdmissionOpen(): boolean {
    const runtime = this.locationOwner.currentRuntime;
    if (runtime !== undefined) return runtime.ownerAdmissionOpen;
    return this.locationOwner.currentStores?.locationStore === undefined;
  }

  async onApplicationBootstrap(): Promise<void> {
    await this.start();
  }

  async onApplicationShutdown(): Promise<void> {
    await this.shutdown();
  }

  private async performMeshDrain(
    meshName: string,
    signal: AbortSignal,
    stopStartingSignal?: AbortSignal
  ): Promise<ZLinkMeshDrainOutcome> {
    return this.serviceRelocation.relocateMesh(
      meshName,
      this.relocationTargetApplicationVersion,
      signal,
      stopStartingSignal
    );
  }

  private async performMeshShutdown(
    meshName: string,
    signal: AbortSignal,
    forceReason?: ZLinkDrainForceReason
  ): Promise<void> {
    const readyDrain = this.instanceReadyDrains.get(meshName);
    if (forceReason !== undefined) {
      readyDrain?.expire(forceReason);
      this.spotNodeRuntime
        ?.meshNode(meshName)
        ?.cancelPendingOperations?.(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'The host stopped before the request completed.'
          )
        );
      this.streamRuntime?.clearMeshLinger(meshName);
    } else {
      await traceShutdownStep(
        'accepted_work.actor_join_sources',
        () => awaitWithDrainSignal(this.serviceRelocation.drainActorJoinSources(meshName), signal),
        meshName
      );
    }
    const shutdownDeadline = this.shutdownDeadline;
    await readyDrain?.drain();
    const closeSpots = () =>
      traceShutdownStep(
        'owner_cleanup.spots',
        async () => {
          const closed = await Promise.allSettled([
            this.spotManager?.drainForShutdown(meshName, signal, shutdownDeadline),
            this.spotNodeRuntime?.entryActivations.get(meshName)?.notifyClosing(shutdownDeadline)
          ]);
          for (const result of closed) if (result.status === 'rejected') throw result.reason;
        },
        meshName
      );
    const notify = () =>
      traceShutdownStep(
        'session_barrier.notify',
        async () => this.streamRuntime?.notifyServerDrain(meshName, shutdownDeadline),
        meshName
      );
    if (forceReason !== undefined) {
      const stopped = await Promise.allSettled([closeSpots(), notify()]);
      for (const result of stopped) if (result.status === 'rejected') throw result.reason;
    } else {
      await closeSpots();
      await notify();
    }
  }

  private async publishMeshRetiring(meshName: string, signal?: AbortSignal): Promise<void> {
    await this.spotNodeRuntime?.publishMeshNodeState(
      ZLinkFrameworkRuntimeState.Relocating,
      signal,
      meshName
    );
  }

  private async publishMeshServing(meshName: string, signal?: AbortSignal): Promise<void> {
    await this.spotNodeRuntime?.reconcileAndPublishMeshNodeState(
      ZLinkFrameworkRuntimeState.Serving,
      meshName,
      signal
    );
  }

  private async publishMeshDraining(meshName: string, signal?: AbortSignal): Promise<void> {
    const node = this.spotNodeRuntime?.meshNode(meshName);
    if (node !== undefined) {
      await node.publishDraining?.();
    }
    await this.spotNodeRuntime?.publishMeshNodeState(
      ZLinkFrameworkRuntimeState.Draining,
      signal,
      meshName
    );
  }

  async preflightAutomaticPeerReadiness(
    deadlineAt: number,
    targetApplicationVersion: bigint,
    stopStartingSignal?: AbortSignal
  ): Promise<ZLinkFrameworkRelocationReason | undefined> {
    if (isAbortRequested(stopStartingSignal)) {
      return ZLinkFrameworkRelocationReason.ShutdownRequested;
    }
    // A host with no local stateful workload (and no in-flight membership operation)
    // has nothing to move. The public Relocate contract completes that case without
    // requiring a replacement target; the host drain still publishes its retiring state below.
    const initialWork = this.checkLocalRelocationWork();
    if (initialWork !== 'continue') return initialWork;
    if (this.options.registration.spotNodes.size === 0) return undefined;
    const location = this.locationOwner.currentRuntime;
    if (location === undefined) return ZLinkFrameworkRelocationReason.StoreUnavailable;

    let storeUnavailable = false;
    while (performance.now() < deadlineAt) {
      if (isAbortRequested(stopStartingSignal)) {
        return ZLinkFrameworkRelocationReason.ShutdownRequested;
      }
      const work = this.checkLocalRelocationWork();
      if (work !== 'continue') return work;
      let peerReady = false;
      try {
        peerReady = await this.hasExactAutomaticPeerReadiness(location, targetApplicationVersion);
        storeUnavailable = false;
      } catch {
        storeUnavailable = true;
      }
      if (isAbortRequested(stopStartingSignal)) {
        return ZLinkFrameworkRelocationReason.ShutdownRequested;
      }
      const afterRead = this.checkLocalRelocationWork();
      if (afterRead !== 'continue') return afterRead;
      if (peerReady) return undefined;
      await waitForPreflightPoll(
        Math.min(
          this.options.registration.locations.options.pollingIntervalMs ??
            zlinkDefaultLocationOptions.pollingIntervalMs,
          Math.max(1, deadlineAt - performance.now())
        ),
        stopStartingSignal
      );
    }
    if (isAbortRequested(stopStartingSignal)) {
      return ZLinkFrameworkRelocationReason.ShutdownRequested;
    }
    const finalWork = this.checkLocalRelocationWork();
    if (finalWork !== 'continue') return finalWork;
    return storeUnavailable
      ? ZLinkFrameworkRelocationReason.StoreUnavailable
      : ZLinkFrameworkRelocationReason.TargetUnavailable;
  }

  private async recheckAutomaticPeerReadinessOnce(
    targetApplicationVersion: bigint
  ): Promise<ZLinkFrameworkRelocationReason | undefined> {
    const work = this.checkLocalRelocationWork();
    if (work !== 'continue') return work;
    if (this.options.registration.spotNodes.size === 0) return undefined;
    const location = this.locationOwner.currentRuntime;
    if (location === undefined) return ZLinkFrameworkRelocationReason.StoreUnavailable;
    try {
      return (await this.hasExactAutomaticPeerReadiness(location, targetApplicationVersion))
        ? undefined
        : ZLinkFrameworkRelocationReason.TargetUnavailable;
    } catch {
      return ZLinkFrameworkRelocationReason.StoreUnavailable;
    }
  }

  private checkLocalRelocationWork():
    'continue' | ZLinkFrameworkRelocationReason.RelocationDisabled | undefined {
    if (!this.hasLocalStatefulRelocationWork()) return undefined;
    if (this.serviceRelocation.hasDisabledRelocationObject()) {
      return ZLinkFrameworkRelocationReason.RelocationDisabled;
    }
    return 'continue';
  }

  private hasLocalStatefulRelocationWork(): boolean {
    const admission = this.admission as ZLinkRuntimeAdmissionGate | undefined;
    if (admission?.hasActiveMembershipOperations === true) return true;
    const spotManager = this.spotManager;
    if (spotManager !== undefined) {
      for (const meshName of this.options.registration.spotNodes.keys()) {
        if (
          spotManager
            .relocationActivations(meshName)
            .some((activation) => !spotManager.isSpotClosing(meshName, activation.spotId))
        )
          return true;
      }
    }
    return (
      this.actorManager
        ?.snapshotStates()
        .some((state) => state.hasActorOrCreation && !state.isClosingConfirmed) ?? false
    );
  }

  private async hasExactAutomaticPeerReadiness(
    location: Pick<ZLinkLocationRuntime, 'listLiveMeshNodes'>,
    targetApplicationVersion: bigint
  ): Promise<boolean> {
    for (const [meshName, registration] of this.options.registration.spotNodes) {
      if (
        (registration.router?.manualConnections?.length ?? 0) > 0 ||
        (registration.router?.manualPeerConnections?.length ?? 0) > 0
      ) {
        continue;
      }
      if (!isObjectHostingSpotNode(registration)) {
        continue;
      }
      const node = this.spotNodeRuntime?.meshNode(meshName);
      if (node === undefined) return false;
      const local = node.status();
      const localDescriptor = this.spotNodeRuntime?.meshNodeDescriptor(meshName);
      if (localDescriptor === undefined) return false;
      const descriptors = await location.listLiveMeshNodes(meshName);
      const peers = node.peers();
      if (
        !hasExactPeerReadiness(
          descriptors,
          {
            ...local,
            applicationVersion: targetApplicationVersion,
            maintenanceWave: localDescriptor.maintenanceWave
          },
          peers
        )
      )
        return false;
    }
    return true;
  }

  async publishHostRelocated(): Promise<void> {
    await Promise.all(
      [...this.options.registration.spotNodes.keys()].map((meshName) =>
        this.spotNodeRuntime?.publishMeshNodeState(
          ZLinkFrameworkRuntimeState.Relocated,
          undefined,
          meshName
        )
      )
    );
  }

  private async publishHostDraining(signal: AbortSignal): Promise<void> {
    try {
      await this.channelRuntime?.beginClientServerDrain(signal);
      const runtime = this.locationOwner.currentRuntime;
      if (runtime !== undefined && !(await runtime.publishDraining(signal))) {
        throw new Error('Draining descriptor publication returned false.');
      }
    } catch (error) {
      throw new ZLinkDrainingStatePublishError(error);
    }
    await awaitWithDrainSignal(this.serviceRelocation.drainTargetAttempts(signal), signal);
  }

  private async cleanupOwnerForDrain(signal: AbortSignal): Promise<void> {
    await this.channelRuntime?.waitForClientServerDrain(signal);
    await this.channelRuntime?.removeClientServerDescriptors(signal);
    await this.spotNodeRuntime?.quiesceLocationAutoConnect();
    this.serviceRelocation.discardUnclaimedTargetAdmissions();
    const runtime = this.locationOwner.currentRuntime;
    if (runtime === undefined) return;
    const owner = runtime.currentOwnerToken;
    try {
      await runtime.cleanupOwner(signal);
      if (owner !== undefined) await this.removeMeshNodeDescriptors(owner, signal);
    } catch (error) {
      throw new ZLinkOwnerCleanupError(error);
    }
  }

  /** A host that ended normally leaves no descriptor, so a restart with the same RID does not wait. */
  private async removeMeshNodeDescriptors(
    owner: ZLinkLocationOwnerToken,
    signal: AbortSignal
  ): Promise<void> {
    const store = this.locationOwner.locationStore();
    await Promise.all(
      [...(this.spotNodeRuntime?.meshNodesByName ?? [])].map(([meshName, node]) =>
        store?.removeMeshNode({ meshName, rid: node.status().routingId }, owner, signal)
      )
    );
  }

  private registerInstanceApplicationLifecycle(
    meshName: string,
    node: ZLinkBackendMeshNode,
    spotManager: DefaultZLinkSpotManager
  ): void {
    const activationNode = node as typeof node & {
      registerInstanceApplicationLifecycle?: (
        lifecycle: ServiceInstanceApplicationLifecycle
      ) => void;
    };
    activationNode.registerInstanceApplicationLifecycle?.({
      isMaterialized: (target) =>
        spotManager.isInstanceMaterialized(
          meshName,
          target.stableType,
          target.targetSpotId as never
        ),
      isMaterializing: (target) =>
        spotManager.isInstanceMaterializing(meshName, target.targetSpotId as never),
      isIdleEvicting: (target) =>
        spotManager.isInstanceSpotIdleEvicting(meshName, target.targetSpotId as never),
      beginIdleEviction: (target) =>
        spotManager.beginInstanceSpotIdleEviction(meshName, target.targetSpotId as never),
      materialize: (target, objectGeneration) =>
        spotManager.materializeInstance(
          meshName,
          target.stableType,
          target.targetSpotId as never,
          objectGeneration,
          this.executionState?.abortController.signal,
          'first-terminal'
        ),
      publish: (target) => spotManager.publishInstance(target, meshName),
      discard: (target) => spotManager.discardInstance(meshName, target.targetSpotId as never),
      beginTerminal: (target) =>
        spotManager.beginInstanceTerminal(
          meshName,
          target.targetSpotId as never,
          target.objectGeneration
        ),
      completeTerminal: (target) =>
        spotManager.completeInstanceTerminal(
          meshName,
          target.targetSpotId as never,
          target.objectGeneration
        )
    });
  }

  setActorManager(actorManager: DefaultZLinkActorManager): void {
    this.actorManager = actorManager;
  }

  setSpotManager(spotManager: DefaultZLinkSpotManager): void {
    this.spotManager = spotManager;
    for (const [meshName, node] of this.spotNodeRuntime?.meshNodesByName ?? []) {
      this.registerInstanceApplicationLifecycle(meshName, node, spotManager);
    }
  }

  createActorManagerOptions(): Pick<
    ZLinkActorManagerOptions,
    | 'joinCoordinator'
    | 'actorMeshNameProvider'
    | 'actorLeaveSpot'
    | 'messageSerializers'
    | 'nativeActorNode'
    | 'nativeActorNodeProvider'
    | 'actorCreatedNodeRidProvider'
    | 'actorRefResolver'
    | 'actorCreatedNotifier'
    | 'actorDestroyedCleanup'
    | 'terminateActorActivation'
    | 'currentEntrySpotTurn'
    | 'locationLifecycle'
    | 'boundSessionFactory'
    | 'shutdownSignal'
    | 'admission'
    | 'activationAdmission'
    | 'placementCreate'
    | 'remoteDestroy'
  > {
    this.ensureLocationRuntime();
    return {
      ...this.actorRuntimeOptionsFactory().createActorManagerOptions(),
      activationAdmission: this.activationAdmission,
      remoteDestroy: async (actor, signal) =>
        (await this.actorPlacement?.destroy(
          actor,
          this.options.registration.requestTimeoutMs,
          async (meshName, fence) => {
            const node = this.spotNodeRuntime?.meshNode(meshName);
            if (node === undefined) {
              throw createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.RouteNotConnected,
                `Actor '${actor.actorId}' owner route is unavailable.`
              );
            }
            await node.sendActorDestroy(fence);
          },
          signal
        )) ?? false,
      placementCreate: async (actorId, actorType, createOnly, call, signal) =>
        await this.admission.runMembershipOperation('Actor create', async () => {
          const placement = this.actorPlacement;
          if (this.locationOwner.locationStore() === undefined || placement === undefined) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
              'Actor creation requires a Location Store.'
            );
          }
          const meshName = this.selectObjectMesh(call.meshName);
          const requestPayload = encodeOutboundCreationPayload(
            call.request,
            this.options.registration.messageSerializers,
            this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink),
            ZLinkDispatchErrorSurface.SpotActor,
            actorId,
            meshName
          );
          return await placement.create(
            actorId,
            actorType,
            createOnly,
            meshName,
            requestPayload,
            call.timeoutMs,
            signal
          );
        })
    };
  }

  createActorClientOptions(): ConstructorParameters<typeof DefaultZLinkActorClient>[0] {
    this.ensureLocationRuntime();
    const options = this.actorRuntimeOptionsFactory().createActorClientOptions();
    this.actorClientLocationResolver = options.locationResolver();
    return {
      ...options,
      dispatchErrors: () => this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink)
    };
  }

  createLocationHandleResolver(): ZLinkStoreLocationResolvers | undefined {
    this.ensureLocationRuntime();
    return this.locationOwner.createRefResolver(this.meshRouters.spotLocationMeshNames());
  }

  createSpotManagerOptions(): Partial<ZLinkSpotManagerOptions> {
    this.ensureLocationRuntime();
    return {
      ...new ZLinkSpotRuntimeOptionsFactory({
        registration: this.options.registration,
        channelTransport: this.channelTransport,
        routeTransport: this.routeTransport,
        addressTransport: this.spotAddressTransport,
        spotPublisherTransport: this.spotPublisherTransport,
        meshRouters: this.meshRouters,
        runtimeEventPublisher: this.runtimeEventPublisher,
        spotNodeRuntime: () => this.spotNodeRuntime,
        actorManager: () => this.actorManager,
        locationLifecycle: () => this.locationOwner.currentLifecycle,
        releaseInstanceAuthority: async (meshName, spotId, objectGeneration, hostShutdown) => {
          await this.locationOwner.currentLifecycle?.releaseSpot(
            meshName,
            spotId,
            objectGeneration,
            hostShutdown
          );
          this.spotNodeRuntime
            ?.meshNode(meshName)
            ?.completeClosedInstance?.(spotId, objectGeneration);
        },
        beginInstanceIdleClosingAuthority: (meshName, spotId, onCommitted) =>
          this.locationOwner.currentLifecycle?.beginInstanceSpotClosing(
            meshName,
            spotId,
            onCommitted
          ) ?? Promise.resolve(undefined),
        beginInstanceClosingAuthority: (meshName, spotId, onCommitted) =>
          this.locationOwner.currentLifecycle?.beginInstanceSpotClosing(
            meshName,
            spotId,
            onCommitted
          ) ?? Promise.resolve(undefined),
        beginUserClosingAuthority: async (meshName, spotId, objectGeneration, onCommitted) => {
          const coordinator = this.userSpotCoordinator;
          const nodeRid = this.spotNodeRuntime?.meshNode(meshName)?.status().routingId;
          if (coordinator === undefined || nodeRid === undefined) {
            throw new ZLinkConfigurationException(
              'User Spot context Close requires its authority coordinator.'
            );
          }
          return await coordinator.beginOwnerClose(
            { spotId: spotId as never, objectGeneration, meshName, nodeRid },
            onCommitted
          );
        },
        createLocationSpotRouteResolver: () => this.createLocationSpotRouteResolver(),
        boundSessionRelay: this.boundSessionRelay,
        actorHandoff: this.actorHandoff,
        dispatchErrorReporter: (errorSink) => this.createDispatchErrorReporter(errorSink),
        runtimeOrPreStartErrorSink: this.runtimeOrPreStartErrorSink,
        detachedTaskRunner: this.detachedTaskRunner(),
        metrics: this.metrics,
        admission: this.admission,
        statefulExecution: {
          admissionOpen: () => this.ownerAdmissionOpen(),
          hostState: () => this.runtimeState
        }
      }).create(this.actorTransferRuntime),
      activationAdmission: this.activationAdmission,
      getHostShutdownDeadline: () => this.shutdownDeadline
    };
  }

  private selectObjectMesh(requestedMeshName: string | undefined): string {
    const objectMeshes = [...this.options.registration.spotNodes]
      .filter(([, node]) => hasObjectClientCapability(node.objectRole))
      .map(([meshName]) => meshName);
    return selectObjectMesh(requestedMeshName, objectMeshes);
  }

  createPublicSpotManager(
    local: DefaultZLinkSpotManager
  ): import('../../contracts').ZLinkSpotManager {
    const locationStore = this.locationOwner.locationStore();
    if (locationStore === undefined) {
      return new ZLinkPublicSpotManager({
        local,
        coordinator: undefined,
        admission: this.admission,
        selectObjectMesh: (meshName) => this.selectObjectMesh(meshName),
        factories: new Map(),
        resolver: () => undefined,
        isLocalNode: () => false,
        defaultTimeoutMs: this.options.registration.requestTimeoutMs,
        messageSerializers: this.options.registration.messageSerializers
      });
    }
    const leaseTracker = this.locationOwner.currentLeaseTracker!;
    const creationReservationTracker = new ZLinkUnconfirmedReservationTracker();
    this.locationOwner.currentRuntime?.addOwnerLeaseRenewedHandler(() => {
      const settling = creationReservationTracker.settleOnRenewal(
        locationStore,
        () => this.locationOwner.currentRuntime?.currentOwnerToken
      );
      if (settling !== undefined) {
        this.detachedTaskRunner().runDetached(
          'Release of unanswered creation reservations',
          () => settling
        );
      }
    });
    const subscribeLeaseEnded = (onEnded: () => void) =>
      this.locationOwner.currentRuntime?.onOwnerLeaseEnded(onEnded) ?? (() => undefined);
    const runtimeStateFor = (meshName: string): ZLinkFrameworkRuntimeState | undefined => {
      const node = this.spotNodeRuntime?.meshNode(meshName);
      if (node === undefined) return undefined;
      if (this.locationOwner.currentRuntime?.ownerAdmissionOpen === false) {
        return ZLinkFrameworkRuntimeState.Preparing;
      }
      switch (node.status().state) {
        case MeshNodeRuntimeState.Preparing:
          return ZLinkFrameworkRuntimeState.Preparing;
        case MeshNodeRuntimeState.Serving:
          return ZLinkFrameworkRuntimeState.Serving;
        case MeshNodeRuntimeState.Retiring:
          return ZLinkFrameworkRuntimeState.Relocating;
        case MeshNodeRuntimeState.Draining:
          return ZLinkFrameworkRuntimeState.Draining;
        case MeshNodeRuntimeState.Stopped:
          return ZLinkFrameworkRuntimeState.Stopped;
        case MeshNodeRuntimeState.Error:
          return ZLinkFrameworkRuntimeState.Error;
        default:
          return undefined;
      }
    };
    const ownerLeaseRenewTimeoutMs =
      this.options.registration.locations.options.ownerLeaseRenewTimeoutMs ??
      zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs;
    this.actorPlacement ??= new ZLinkActorPlacementCoordinator({
      store: locationStore,
      leaseTracker,
      shutdownSignal: () => this.executionState?.abortController.signal,
      admission: this.admission,
      reservationTracker: creationReservationTracker,
      ownerLeaseRenewTimeoutMs,
      targetHost: (meshName) => {
        const node = this.spotNodeRuntime?.meshNode(meshName);
        const registration = this.options.registration.spotNodes.get(meshName);
        const entrySpotId = this.spotNodeRuntime?.meshNodeDescriptor(meshName)?.entrySpotId;
        if (node === undefined || registration === undefined || entrySpotId === undefined) {
          return undefined;
        }
        const status = node.status();
        return {
          meshName,
          nodeRid: status.routingId as RoutingId,
          nodeGeneration: status.lifecycleGeneration,
          entrySpotId,
          owner: () => this.locationOwner.currentRuntime?.currentOwnerToken,
          state: () => runtimeStateFor(meshName),
          canHostActor: (stableType) => registrationAcceptsNewActor(registration, stableType),
          subscribeLeaseEnded,
          shutdownSignal: this.shutdownRequested.signal
        };
      },
      remoteCreate: (meshName, targetNodeRid, request, payload, timeoutMs) => {
        const node = this.spotNodeRuntime?.meshNode(meshName);
        if (node === undefined) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
            `RouteMesh '${meshName}' has no local client node.`
          );
        }
        return node.requestActorCreate(targetNodeRid, request, payload, timeoutMs);
      },
      decodeRemoteReply: (payload) => {
        const message = RuntimeMessage.from(payload);
        try {
          return decodeFrameworkPayloadMessage(
            message,
            this.options.registration.messageSerializers
          );
        } finally {
          message.close();
        }
      },
      target: async (requestedMesh, stableType, signal, excluded) => {
        const meshName = this.selectObjectMesh(requestedMesh);
        const meshNode = this.spotNodeRuntime?.meshNode(meshName);
        const selected =
          await this.spotNodeRuntime?.locationAutoConnect?.requestSources.selectPlacement(
            meshName,
            'actor',
            stableType,
            meshNode,
            signal,
            excluded
          );
        if (selected === undefined) return undefined;
        const localStatus = meshNode?.status();
        if (localStatus === undefined) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
            `RouteMesh '${meshName}' has no local client node.`
          );
        }
        return {
          meshName,
          nodeRid: selected.rid,
          nodeGeneration: selected.lifecycleGeneration,
          sourceNodeRid: String(localStatus.routingId),
          sourceNodeGeneration: localStatus.lifecycleGeneration,
          entrySpotId: selected.entrySpotId!,
          owner: {
            ownerId: selected.ownerId,
            leaseGeneration: selected.leaseGeneration
          },
          isLocal:
            routingIdsEqual(localStatus.routingId, selected.rid) &&
            localStatus.lifecycleGeneration === selected.lifecycleGeneration
        };
      }
    });
    const encodeUserSpotCreationReply = (reply: unknown) => {
      const message = encodeFrameworkPayloadMessage(
        reply,
        this.options.registration.messageSerializers
      );
      try {
        return Buffer.from(message.data());
      } finally {
        message.close();
      }
    };
    const coordinator = (this.userSpotCoordinator = new ZLinkUserSpotCreationCoordinator({
      reportCleanupError: (error) =>
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          'User Spot creation cleanup',
          error
        ),
      store: locationStore,
      leaseTracker,
      shutdownSignal: () => this.executionState?.abortController.signal,
      admission: this.admission,
      reservationTracker: creationReservationTracker,
      ownerLeaseRenewTimeoutMs,
      sourceNode: (meshName) => {
        const status = this.spotNodeRuntime?.meshNode(meshName)?.status();
        if (status === undefined) return undefined;
        return {
          nodeRid: status.routingId as RoutingId,
          nodeGeneration: status.lifecycleGeneration
        };
      },
      targetHost: (meshName) => {
        const node = this.spotNodeRuntime?.meshNode(meshName);
        if (node === undefined) return undefined;
        const status = node.status();
        return {
          meshName,
          nodeRid: status.routingId as RoutingId,
          nodeGeneration: status.lifecycleGeneration,
          owner: () => this.locationOwner.currentRuntime?.currentOwnerToken,
          state: () => runtimeStateFor(meshName),
          canHostSpot: (stableType) => factories.get(meshName)?.has(stableType) === true,
          subscribeLeaseEnded,
          shutdownSignal: this.shutdownRequested.signal
        };
      },
      joinPendingClose: (record, signal) =>
        this.spotManager?.joinCloseOperation(
          record.target.spotId as RoutingId,
          record.target.objectGeneration,
          record.target.authorityOwnerGeneration,
          signal,
          record.target.expectedStoreVersion
        ),
      writeAuthority: this.writeAuthority,
      publishReadyRoute: (meshName, route, authority) => {
        this.locationOwner.currentLifecycle?.confirmAuthority(
          encodeAuthorityKey('user_spot', String(route.spot.spotId)),
          authority
        );
        this.spotNodeRuntime?.meshNode(meshName)?.rememberSpotRoute?.(route);
      },
      forgetReadyRoute: (meshName, route) => {
        this.cachedLocationSpotRouteResolver?.invalidate?.(route.spot.spotId);
        this.spotNodeRuntime
          ?.meshNode(meshName)
          ?.forgetSpotRoute?.(route.spot, route.authorityOwnerGeneration, route.storeVersion);
      },
      remoteCreate: (meshName, targetNodeRid, request, payload, timeoutMs) => {
        const node = this.spotNodeRuntime?.meshNode(meshName);
        if (node === undefined) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
            `RouteMesh '${meshName}' has no local client node.`
          );
        }
        return node.requestUserSpotCreate(targetNodeRid, request, payload, timeoutMs);
      },
      encodeRemoteReply: encodeUserSpotCreationReply,
      decodeRemoteReply: (payload) => {
        const message = RuntimeMessage.from(payload);
        try {
          return decodeFrameworkPayloadMessage(
            message,
            this.options.registration.messageSerializers
          );
        } finally {
          message.close();
        }
      },
      target: async (request, signal, excluded) => {
        const meshName = this.selectObjectMesh(request.meshName);
        const meshNode = this.spotNodeRuntime?.meshNode(meshName);
        const selected =
          await this.spotNodeRuntime?.locationAutoConnect?.requestSources.selectPlacement(
            meshName,
            'user_spot',
            request.stableType,
            meshNode,
            signal,
            excluded
          );
        if (selected === undefined) return undefined;
        const localStatus = meshNode?.status();
        return {
          meshName,
          nodeRid: selected.rid,
          nodeGeneration: selected.lifecycleGeneration,
          descriptorRevision: selected.descriptorRevision,
          owner: {
            ownerId: selected.ownerId,
            leaseGeneration: selected.leaseGeneration
          },
          isLocal:
            localStatus !== undefined &&
            routingIdsEqual(localStatus.routingId, selected.rid) &&
            localStatus.lifecycleGeneration === selected.lifecycleGeneration
        };
      }
    }));
    const factories = new Map(
      [...this.options.registration.spotNodes].map(([meshName, node]) => [
        meshName,
        new Map(Object.entries(node.spotFactoryRegistrations ?? {}))
      ])
    );
    const registerUserSpotHandlers = (runtime: ZLinkSpotNodeRuntimeManager) => {
      for (const [meshName] of this.options.registration.spotNodes) {
        const node = runtime.meshNode(meshName);
        if (node === undefined) continue;
        node.registerUserSpotOperationHandler({
          create: (record, appPayload, signal) =>
            runTargetCreationAdmission(this.admission, 'User Spot create', async () => {
              const creation = local.beginUserSpotCreation(meshName, record.spotId as never);
              const coordinated = await coordinator.handleRemoteCreate(
                { ...record, meshName },
                appPayload.payload,
                async (requestPayload, authority, createSignal) => {
                  const selected = factories.get(meshName)?.get(record.stableType);
                  if (selected === undefined) {
                    throw creationPreparationError(
                      new ZLinkConfigurationException(
                        `User Spot factory '${record.stableType}' is not registered on RouteMesh '${meshName}'.`
                      )
                    );
                  }
                  const request = readFrameworkCreationPayload(
                    requestPayload,
                    this.options.registration.messageSerializers
                  );
                  return creation.materialize(
                    selected.implementation as never,
                    request,
                    {
                      stableType: record.stableType,
                      objectGeneration: authority.objectGeneration,
                      authorityOwnerGeneration: authority.authorityOwnerGeneration
                    },
                    createSignal
                  );
                },
                async (cleanupSignal) => {
                  await creation.discard(cleanupSignal);
                },
                signal
              );
              const reply = coordinated.result.reply;
              const bytes =
                coordinated.encodedReply ??
                (reply !== undefined && coordinated.result.state !== ZLinkSpotCreateState.Existing
                  ? encodeUserSpotCreationReply(reply)
                  : undefined);
              const payload =
                bytes === undefined
                  ? undefined
                  : {
                      packetName: 'ZLinkFrameworkUserSpotReply',
                      contentType: ZlinkStreamContentType.Raw,
                      payload: Buffer.from(bytes)
                    };
              return {
                terminalResult: RequestResult.Ok,
                failureCode: ServiceWireFrameworkErrorCode.none,
                tail: {
                  kind: 'userSpotCreate' as const,
                  createResult:
                    coordinated.result.state === ZLinkSpotCreateState.Existing
                      ? ('existing' as const)
                      : coordinated.result.state === ZLinkSpotCreateState.Created
                        ? ('created' as const)
                        : ('rejected' as const),
                  spotId: String(coordinated.spot.spotId),
                  objectGeneration: coordinated.spot.objectGeneration
                },
                ...(payload === undefined ? {} : { payload })
              };
            }),
          destroyActor: (fence) => {
            const actors = this.actorManager;
            const completions = runtime.meshCompletionTable(meshName);
            if (actors !== undefined && completions !== undefined) {
              this.detachedTaskRunner().runDetached('Remote Actor destroy', () =>
                actors.destroyOwnedActor(fence, node, completions)
              );
            }
          },
          createActor: (record, appPayload, signal) =>
            runTargetCreationAdmission(this.admission, 'Actor create', async () => {
              const actorPlacement = this.actorPlacement;
              const actors = this.actorManager;
              if (actorPlacement === undefined || actors === undefined) {
                throw new ZLinkConfigurationException(
                  'Actor placement target runtime is not initialized.'
                );
              }
              return await actorPlacement.handleRemoteCreate(
                record,
                appPayload.payload,
                async (requestPayload, authority, createSignal) => {
                  const registration = this.options.registration.spotNodes.get(meshName);
                  if (
                    registration === undefined ||
                    !registrationAcceptsNewActor(registration, record.stableType)
                  ) {
                    // Framework failure before the callback (Actor model §6.3): the reservation is
                    // cancelled and the requester excludes this host run.
                    throw createInternalFrameworkException(
                      ZLinkFrameworkInternalErrorKind.RouteNotConnected,
                      `RouteMesh '${meshName}' registers no Entry Spot type that accepts Actor type '${record.stableType}'.`
                    );
                  }
                  let request: ZLinkMessage;
                  try {
                    request = readFrameworkCreationPayload(
                      requestPayload,
                      this.options.registration.messageSerializers
                    );
                  } catch (error) {
                    return {
                      result: 'failed' as const,
                      error: createInternalFrameworkException(
                        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
                        'Actor creation request could not be decoded.',
                        false,
                        error
                      )
                    };
                  }
                  const entrySpotId =
                    this.spotNodeRuntime?.meshNodeDescriptor(meshName)?.entrySpotId;
                  if (entrySpotId === undefined) {
                    throw new ZLinkConfigurationException(
                      `Remote Actor creation requires the '${meshName}' MeshNode Entry Spot descriptor.`
                    );
                  }
                  const entrySpot = node.entrySpot().status();
                  const local = await actors.createReservedActorResult(
                    record.actorId,
                    record.stableType,
                    request,
                    createSignal,
                    () => {
                      const nativeActorRef = node.restoreActorAuthority?.(
                        record.actorId,
                        record.stableType,
                        authority.objectGeneration,
                        authority.authorityOwnerGeneration,
                        String(entrySpot.routingId),
                        entrySpot.lifecycleGeneration,
                        1n
                      );
                      if (nativeActorRef === undefined) {
                        throw new ZLinkConfigurationException(
                          'Remote Actor creation requires native authority restoration support.'
                        );
                      }
                      return nativeActorRef;
                    }
                  );
                  if (local.status === 'failed') {
                    return {
                      result: 'failed' as const,
                      error: createInternalFrameworkException(
                        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
                        'Actor creation callback failed.',
                        false,
                        local.error
                      )
                    };
                  }
                  const encodeActorReply = (value: unknown): Buffer | undefined => {
                    if (value === undefined) return undefined;
                    const encoded = encodeFrameworkPayloadMessage(
                      value,
                      this.options.registration.messageSerializers
                    );
                    try {
                      return Buffer.from(encoded.data());
                    } finally {
                      encoded.close();
                    }
                  };
                  if (local.status === 'rejected') {
                    let reply: Buffer | undefined;
                    try {
                      reply = encodeActorReply(local.reply);
                    } catch (error) {
                      return {
                        result: 'failed' as const,
                        error: createInternalFrameworkException(
                          ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
                          'Actor creation reply could not be encoded.',
                          false,
                          error
                        )
                      };
                    }
                    return {
                      result: 'rejected' as const,
                      ...(reply === undefined ? {} : { reply })
                    };
                  }
                  if (
                    local.actorRef.objectGeneration !== authority.objectGeneration ||
                    !routingIdsEqual(local.actorRef.nodeRid, record.targetNodeRid)
                  ) {
                    throw createInternalFrameworkException(
                      ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
                      `Actor '${record.actorId}' native authority does not match its placement reservation.`
                    );
                  }
                  let reply: Buffer | undefined;
                  try {
                    reply = encodeActorReply(local.reply);
                  } catch (error) {
                    await actors
                      .discardCreatedActor(record.actorId, authority.objectGeneration)
                      .catch(() => undefined);
                    return {
                      result: 'failed' as const,
                      error: createInternalFrameworkException(
                        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
                        'Actor creation reply could not be encoded.',
                        false,
                        error
                      )
                    };
                  }
                  return {
                    result: 'created' as const,
                    actor: {
                      ...local.actorRef,
                      meshName
                    },
                    entrySpotId,
                    entrySpotGeneration: entrySpot.lifecycleGeneration,
                    ...(reply === undefined ? {} : { reply }),
                    onPublished: (ready) => actors.adoptCreatedAuthority(record.actorId, ready),
                    discard: async () => {
                      await actors.discardCreatedActor(record.actorId, authority.objectGeneration);
                    }
                  };
                },
                signal,
                meshName
              );
            }),
          close: async (record, signal) => {
            return {
              terminalResult: RequestResult.Ok,
              failureCode: ServiceWireFrameworkErrorCode.none,
              tail: {
                kind: 'userSpotClose' as const,
                closed: await coordinator.handleRemoteClose(
                  record,
                  (spot, beginAuthority, closeSignal) =>
                    local.closeUserWithAuthority(
                      spot.meshName,
                      spot.spotId,
                      beginAuthority,
                      closeSignal,
                      new Date(Number(record.deadlineUnixMs))
                    ),
                  signal,
                  (spot) => local.isSpotClosing(spot.meshName, spot.spotId)
                )
              }
            };
          }
        });
      }
    };
    this.registerUserSpotHandlers = registerUserSpotHandlers;
    if (this.spotNodeRuntime !== undefined) {
      registerUserSpotHandlers(this.spotNodeRuntime);
    }
    return new ZLinkPublicSpotManager({
      local,
      coordinator,
      admission: this.admission,
      selectObjectMesh: (meshName) => this.selectObjectMesh(meshName),
      factories,
      dispatchErrors: this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink),
      resolver: () => this.createLocationSpotRouteResolver(),
      forgetReadyRoute: (spot, snapshot) => {
        coordinator.forgetReadyRoute(spot.spotId, snapshot);
      },
      isLocalNode: (meshName, nodeRid) => {
        const status = this.spotNodeRuntime?.meshNode(meshName)?.status();
        return status !== undefined && routingIdsEqual(status.routingId, nodeRid);
      },
      remoteClose: (meshName, targetNodeRid, request, timeoutMs) => {
        const node = this.spotNodeRuntime?.meshNode(meshName);
        if (node === undefined) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
            `RouteMesh '${meshName}' has no local client node.`
          );
        }
        return node.requestUserSpotClose(targetNodeRid, request, timeoutMs);
      },
      defaultTimeoutMs: this.options.registration.requestTimeoutMs,
      messageSerializers: this.options.registration.messageSerializers
    });
  }

  private actorRuntimeOptionsFactory(): ZLinkActorRuntimeOptionsFactory {
    return new ZLinkActorRuntimeOptionsFactory({
      requests: this.requests,
      transportDeliveryGate: () => this.actorTransportDeliveryGate,
      discardActorActivation: (actor, error) => {
        this.spotNodeRuntime?.discardActorActivation(actor, error);
        this.spotManager?.discardActorActivation(actor, error);
      },
      terminateActorActivation: (actor, publishClosing, terminal) => {
        const cleanup = async () => {
          await this.serviceRelocation.drainTargetActorRelocation(actor);
          await terminal();
        };
        if (this.spotNodeRuntime !== undefined) {
          return this.spotNodeRuntime.terminateActorActivation(actor, publishClosing, cleanup);
        }
        return startActorTeardown(publishClosing, cleanup);
      },
      currentEntrySpotTurn: (actor) => this.spotNodeRuntime?.currentEntrySpotTurn(actor),
      registration: this.options.registration,
      messageFlow: () => this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink).flow,
      dispatchErrors: () => this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink),
      routeTransport: this.routeTransport,
      streamBindingRuntime: this.streamBindingRuntime,
      spotManager: () => this.spotManager,
      actorManager: () => this.actorManager,
      resolveMeshNode: (meshName) => this.spotNodeRuntime?.resolveMeshNode(meshName),
      requireMeshNode: (meshName) => this.requireMeshNode(meshName),
      boundSessionRoute: (sessionNodeRid, previousRoute) =>
        this.meshRouters.remoteBoundSessionTargetForSource(sessionNodeRid, previousRoute),
      resolveMeshCompletions: (meshName) =>
        this.spotNodeRuntime?.resolveMeshCompletionTable(meshName),
      notifyEntrySpotActorCreated: (meshName, nodeRid, actor, createRequest, signal) =>
        this.spotNodeRuntime?.notifyEntrySpotActorCreated(
          meshName,
          nodeRid,
          actor,
          createRequest,
          signal
        ) ?? Promise.resolve(undefined),
      notifyEntrySpotActorJoined: (actor, signal) =>
        this.spotNodeRuntime?.notifyEntrySpotActorJoined(actor, signal) ?? Promise.resolve(),
      notifyEntrySpotActorLeft: (actor, signal) =>
        this.spotNodeRuntime?.notifyEntrySpotActorLeft(actor, signal) ?? Promise.resolve(),
      locationLifecycle: () => this.locationOwner.currentLifecycle,
      primaryMeshName: () => this.meshRouters.primaryMeshName(),
      actorMeshName: (actorType) => this.meshRouters.actorMeshName(actorType),
      selectEntrySpot: async (meshName, actorType, signal) =>
        this.spotNodeRuntime?.locationAutoConnect?.requestSources.selectPlacement(
          meshName,
          'actor',
          actorType,
          this.spotNodeRuntime.meshNode(meshName),
          signal
        ),
      createLocationSpotRouteResolver: () => this.createLocationSpotRouteResolver(),
      createActorLocationResolver: () => this.createActorLocationResolver(),
      forgetDestroyedActorRef: (actorId) => this.destroyedActorRefs.delete(actorId),
      rememberDestroyedActorRef: (actorId, actorRef) =>
        this.destroyedActorRefs.set(actorId, actorRef),
      invalidateActorRoute: (actorId) =>
        this.actorClientLocationResolver?.invalidateActorRoute(actorId),
      publishActorAuthority: async (
        actorType,
        actorRef,
        ownerNodeGeneration,
        requestBytes,
        signal
      ) => {
        const store = this.locationOwner.currentStores?.locationStore;
        if (store === undefined) return;
        const owner = this.locationOwner.currentRuntime?.currentOwnerToken;
        const meshName = this.meshRouters.actorMeshName(actorType);
        if (owner === undefined || meshName === undefined) {
          throw new ZLinkConfigurationException(
            `Actor '${actorRef.actorId}' authority requires an active owner and Actor RouteMesh.`
          );
        }
        const entrySpotId = this.spotNodeRuntime?.entrySpotIdForMesh(meshName);
        if (entrySpotId === undefined) {
          throw new ZLinkConfigurationException(
            `Actor '${actorRef.actorId}' authority requires its RouteMesh Entry Spot.`
          );
        }
        const authority = await publishInitialActorAuthority(
          store,
          {
            actorType,
            actor: actorRef,
            meshName,
            ownerNodeGeneration,
            owner,
            spotId: entrySpotId,
            spotGeneration: ownerNodeGeneration,
            spotKind: ZLinkSpotKind.Entry,
            requestBytes
          },
          signal
        );
        this.locationOwner.currentLifecycle?.confirmAuthority(
          encodeAuthorityKey('actor', actorRef.actorId),
          authority
        );
      },
      reportPostCommitError: (error) =>
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          'post-commit actor binding',
          error
        ),
      reportBoundSessionSendError: (error) =>
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          'bound session one-way submit',
          error
        ),
      actorHandoff: this.actorHandoff,
      actorTransferRuntime: this.actorTransferRuntime,
      actorJoinRelocation: this.serviceRelocation,
      actorTransferRegistry: this.actorTransferRegistry,
      shutdownSignal: () => this.executionState?.abortController.signal,
      metrics: this.metrics,
      admission: this.admission,
      actorPacketTargetForState: (actorId) =>
        this.boundSessionRelay.actorPackets.actorPacketTargetForState(actorId),
      flowCreationEnabled: () => this.flowCreationEnabled(),
      traceBoundSessionSend: (actorId, packetName) => {
        const flow = this.createDispatchErrorReporter(this.runtimeOrPreStartErrorSink).flow;
        flowIfEnabled(flow, ZLinkMessageFlowOutcome.Sent)?.trace({
          outcome: ZLinkMessageFlowOutcome.Sent,
          surface: ZLinkDispatchErrorSurface.SpotActor,
          messageKind: ZLinkDispatchMessageKind.ActorSend,
          packetName,
          actorId
        });
      }
    });
  }

  private createChannelRuntimeOptions() {
    return new ZLinkChannelRuntimeOptionsFactory({
      monitoringAdapter: this.backendAdapterFactory.createMonitoringAdapter(),
      messageFlowModeCell: this.messageFlowModeCell,
      telemetryLease: this.telemetryLease,
      boundSessionRelay: this.boundSessionRelay,
      applicationJobQueue: this.applicationJobQueue,
      outboundDrainingSignal: () => this.outboundDrainingSignal,
      spotManager: () => this.spotManager,
      oneWayFailureSink: (error) =>
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException('channel one-way submit', error)
    }).create();
  }

  createSpotNodeRuntimeOptions(
    context: ZLinkBackendContext,
    dispatchErrors: ZLinkDispatchErrorReporter
  ) {
    const options = new ZLinkSpotNodeRuntimeOptionsFactory({
      registration: this.options.registration,
      backendAdapterFactory: this.backendAdapterFactory,
      context,
      channelTransport: this.channelTransport,
      routeTransport: this.routeTransport,
      addressTransport: this.spotAddressTransport,
      spotPublisherTransport: this.spotPublisherTransport,
      meshRouters: this.meshRouters,
      providerResolver: this.options.providerResolver,
      dispatchErrors,
      runtimeEventPublisher: this.runtimeEventPublisher,
      entryActorRuntime: this.entryActorRuntime,
      boundSessionRelay: this.boundSessionRelay,
      actorHandoff: this.actorHandoff,
      detachedTaskRunner: this.detachedTaskRunner(),
      metrics: this.metrics,
      applicationJobQueue: this.applicationJobQueue,
      applicationJobReceiveFlowFailureSink: (error) =>
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          'RouteMesh receive-flow configuration',
          error
        )
    }).create();
    return {
      ...options,
      admission: this.admission,
      errorSink: this.runtimeOrPreStartErrorSink,
      peerAdmissionSealed: (meshName: string) => this.admission.isSealed(meshName),
      preSubmitAbortSignal: () => this.shutdownRequested.signal,
      applicationPreSubmitAbortSignal: () => this.outboundDrainingSignal,
      routeActorJoinIngress: (
        meshName: string,
        ...args: Parameters<
          import('../foundation/service-stateful-runtime').ZLinkActorJoinIngressRouter
        >
      ) => this.spotManager?.routeActorJoinIngress(meshName, ...args) === true,
      relocationRequestAdmission: (
        meshName: string,
        request: import('../foundation/service-stateful-runtime').ServiceRelocationRequest
      ) => this.serviceRelocation.resolveTargetRequestAdmission(meshName, request),
      messageFollowReceiver: (record: ServiceMessageFollowRecord) => {
        if (record.source.kind === 'actor') {
          this.actorClientLocationResolver?.invalidateActorRouteIfMatches({
            actorId: record.source.actor.actorId,
            objectGeneration: record.source.actor.generation,
            targetNodeRid: record.source.targetNodeRid,
            targetNodeGeneration: record.source.targetNodeGeneration,
            authorityOwnerGeneration: record.source.authorityOwnerGeneration,
            ownerLeaseGeneration: record.source.ownerLeaseGeneration
          });
          return;
        }
        this.actorClientLocationResolver?.invalidateSpotRouteIfMatches({
          spotId: record.source.spot.spotId,
          objectGeneration: record.source.spot.generation,
          targetNodeRid: record.source.targetNodeRid,
          targetNodeGeneration: record.source.targetNodeGeneration,
          authorityOwnerGeneration: record.source.authorityOwnerGeneration,
          ownerLeaseGeneration: record.source.ownerLeaseGeneration
        });
      },
      meshRecordDispatcher: (meshName: string, owner: ReadyRecord, record: ReceiveRecord) =>
        this.dispatchMeshRecord(
          currentApplicationJobOrigin,
          meshName,
          owner,
          record,
          this.executionState?.abortController.signal
        ),
      activationConcurrency: (meshName: string) => this.activationAdmission.current(meshName)
    };
  }

  private dispatchMeshNodeRecord(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    const control = this.serviceRelocation.tryHandleControl(meshName, record, signal);
    if (control instanceof Promise && completesAfterReceive(record.serviceIngress?.wire.command)) {
      // tryHandleControl logs these errors before rejecting; the receive dispatcher must not wait.
      void control.catch(() => undefined);
      return;
    }
    if (control instanceof Promise)
      return control.then((handled) =>
        handled ? undefined : this.dispatchMeshNodePayload(meshName, record, signal, admit)
      );
    if (!control) return this.dispatchMeshNodePayload(meshName, record, signal, admit);
  }

  private dispatchMeshNodePayload(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    const channelRuntime = this.channelRuntime;
    if (channelRuntime === undefined) {
      throw new ZLinkConfigurationException(
        'MeshNode node-direct dispatch requires the channel runtime.'
      );
    }
    return channelRuntime.dispatchMeshRoute(meshName, record, signal, admit);
  }

  dispatchMeshRecord(
    applicationJobOrigin: () => ApplicationJobOrigin,
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    signal?: AbortSignal
  ): void | Promise<void> {
    if (record.operationKind === OperationKind.ActorJoin) {
      if (this.spotManager === undefined) {
        throw new ZLinkConfigurationException(
          'MeshNode Actor join dispatch requires the Spot manager.'
        );
      }
      return this.spotManager.dispatchMeshActorJoin(meshName, owner, record);
    }
    if (record.kind === ReceiveKind.ActorBinding)
      return this.dispatchMeshActorBinding(meshName, record, signal);
    switch (record.kind) {
      case ReceiveKind.ChannelSend:
      case ReceiveKind.ChannelRequest: {
        const channelRuntime = this.channelRuntime;
        if (channelRuntime === undefined) {
          throw new ZLinkConfigurationException(
            'MeshNode channel dispatch requires the channel runtime.'
          );
        }
        return channelRuntime.dispatchMeshChannel(
          meshName,
          record,
          signal,
          (dispatch, onRejected, receiver, context) =>
            this.admitMeshDispatch(
              meshName,
              record,
              'RouteMesh channel dispatch',
              dispatch,
              onRejected,
              receiver,
              context
            )
        );
      }
      case ReceiveKind.NodeSend:
      case ReceiveKind.NodeRequest: {
        return this.dispatchMeshNodeRecord(
          meshName,
          record,
          signal,
          (dispatch, onRejected, receiver, context) =>
            this.admitMeshDispatch(
              meshName,
              record,
              'RouteMesh node dispatch',
              dispatch,
              onRejected,
              receiver,
              context
            )
        );
      }

      case ReceiveKind.SpotSend:
      case ReceiveKind.SpotRequest:
      case ReceiveKind.SpotMulticast:
        return this.dispatchMeshSpotRecord(
          meshName,
          owner,
          record,
          (dispatch, onRejected, receiver, context) =>
            this.admitMeshDispatch(
              meshName,
              record,
              'RouteMesh Spot dispatch',
              dispatch,
              onRejected,
              receiver,
              context
            )
        );
      case ReceiveKind.InstanceSpotActivation:
        if (this.spotManager === undefined) {
          throw new ZLinkConfigurationException(
            'MeshNode Instance Spot dispatch requires the Spot manager.'
          );
        }
        return this.spotManager.dispatchMeshInstance(
          meshName,
          owner,
          record,
          (dispatch, onRejected, receiver, context) =>
            this.admitMeshDispatch(
              meshName,
              record,
              'RouteMesh Instance Spot dispatch',
              dispatch,
              onRejected,
              receiver,
              context
            )
        );
      case ReceiveKind.SpotControl:
        if (this.spotManager === undefined) {
          throw new ZLinkConfigurationException(
            'MeshNode Spot control dispatch requires the Spot manager.'
          );
        }
        return this.spotManager.dispatchMeshSpotControl(meshName, owner, record);
      case ReceiveKind.ActorSend:
      case ReceiveKind.ActorRequest:
        if (this.spotManager === undefined) {
          throw new ZLinkConfigurationException(
            'MeshNode Actor dispatch requires the Spot manager.'
          );
        }
        return this.spotManager.dispatchMeshActor(
          applicationJobOrigin(),
          meshName,
          owner,
          record,
          (dispatch, onRejected, receiver, context) =>
            this.admitMeshDispatch(
              meshName,
              record,
              'RouteMesh Actor dispatch',
              dispatch,
              onRejected,
              receiver,
              context
            )
        );
      case ReceiveKind.SendReady:
        return Promise.resolve();
      default:
        throw new ZLinkConfigurationException(
          `MeshNode record kind '${record.kind}' does not yet have a registered framework consumer.`
        );
    }
  }

  private admitMeshDispatch<TReceiver = void, TContext = void>(
    meshName: string,
    record: ReceiveRecord,
    operation: string,
    dispatch: (this: TReceiver, context: TContext) => void | Promise<void>,
    onRejected?: (this: TReceiver, error: unknown, context: TContext) => void | Promise<void>,
    receiver?: TReceiver,
    context?: TContext
  ): void | Promise<void> {
    // Execution gate §13 and host relocation §14 keep control progress independent
    // of new application admission. Disconnect callbacks still use their owner gate.
    if (record.domain === ReadyDomain.Infrastructure)
      return dispatch.call(receiver as TReceiver, context as TContext);
    if (
      (record.kind === ReceiveKind.ActorSend || record.kind === ReceiveKind.ActorRequest) &&
      !this.admission.accepts(meshName, record.kind) &&
      record.parts.length > 0 &&
      decodeStreamHeader(record.parts[0].data(), this.flowCreationEnabled()).name ===
        ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET
    ) {
      return dispatch.call(receiver as TReceiver, context as TContext);
    }
    return this.admission.run(
      meshName,
      operation,
      dispatch,
      record.kind,
      onRejected,
      receiver,
      context,
      record.acceptedObjectWork
    );
  }

  async dispatchMeshActorBinding(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal
  ): Promise<void> {
    if (record.kindData?.kind !== 'actorBinding') {
      throw new ZLinkConfigurationException(
        'MeshNode Actor binding record has no binding generation.'
      );
    }
    const binding = record.kindData;
    const replyBindingFailure = (kind: ZLinkFrameworkInternalErrorKind): void => {
      const terminal = internalFrameworkWireReply(kind);
      if (
        record.replyFailure?.(terminal.terminalResult, terminal.failureCode) !== SubmitResult.Ok
      ) {
        throw new ZLinkConfigurationException(
          `MeshNode Actor binding target '${binding.actor.actorId}' failure acknowledgement failed.`
        );
      }
    };
    const replyBindingSuccess = (): void => {
      if (record.reply(Buffer.alloc(0)) !== SubmitResult.Ok) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorLocationStale,
          `MeshNode Actor binding target '${binding.actor.actorId}' acknowledgement failed.`
        );
      }
    };
    const state = this.actorManager?.getState(binding.actor.actorId);
    const nativeActorRef = state?.nativeActorRef;
    if (
      state === undefined ||
      nativeActorRef === undefined ||
      nativeActorRef.actorId !== binding.actor.actorId ||
      !routingIdsEqual(nativeActorRef.nodeRid, binding.actor.nodeRid)
    ) {
      replyBindingFailure(ZLinkFrameworkInternalErrorKind.ActorLocationStale);
      return;
    }
    if (nativeActorRef.generation !== binding.actor.generation) {
      replyBindingFailure(ZLinkFrameworkInternalErrorKind.ActorGenerationStale);
      return;
    }
    const node = state.meshName === meshName ? this.spotNodeRuntime?.meshNode(meshName) : undefined;
    const localStatus = node?.status();
    // ownsLocation tracks local cleanup responsibility, not Actor authority.
    // A relocation target can exact-read committed authority without owning that cleanup.
    if (
      localStatus === undefined ||
      !routingIdsEqual(localStatus.routingId, binding.actor.nodeRid) ||
      localStatus.lifecycleGeneration !== binding.actorNodeGeneration ||
      state.locationGeneration !== binding.authorityOwnerGeneration ||
      state.isMoving
    ) {
      replyBindingFailure(ZLinkFrameworkInternalErrorKind.ActorLocationStale);
      return;
    }
    const sessionOwnerIsLocal =
      routingIdsEqual(localStatus.routingId, binding.sessionNodeRid) &&
      localStatus.lifecycleGeneration === binding.sessionOwnerNodeGeneration;
    if (binding.transition === 'tombstone') {
      const actorRef: ActorRef = {
        actorId: binding.actor.actorId,
        objectGeneration: binding.actor.generation,
        meshName,
        nodeRid: binding.actor.nodeRid
      };
      if (sessionOwnerIsLocal) {
        releaseApplicationJobPermitBeforeHandler();
        await this.streamBindingRuntime.retireRemoteBinding(
          actorRef,
          binding.sessionRid,
          binding.bindingGeneration,
          signal
        );
      }
      state.retireBoundSessionBinding(binding);
      replyBindingSuccess();
      return;
    }
    const target = this.boundSessionRelay.boundSessions.resolveRemoteBoundSessionTarget(
      binding.sessionNodeRid,
      binding.sessionRid
    );
    if (target === undefined) {
      replyBindingFailure(ZLinkFrameworkInternalErrorKind.ActorLocationStale);
      return;
    }
    const incomingTarget = {
      ...target,
      sessionNodeRid: binding.sessionNodeRid,
      sessionRid: binding.sessionRid,
      sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
      sessionOwnerId: binding.sessionOwnerId,
      sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
      bindingGeneration: binding.bindingGeneration
    };
    const spotManager = this.spotManager;
    if (spotManager === undefined || state.meshName === undefined) {
      replyBindingFailure(ZLinkFrameworkInternalErrorKind.ActorLocationStale);
      return;
    }

    const actor = state.actor;
    const boundCallback = actor?.onSessionBound;
    const currentAtAdmission = state.boundSession;
    if (
      actor === undefined ||
      (boundCallback === undefined &&
        (actor.onDuplicateBind === undefined ||
          currentAtAdmission === undefined ||
          samePhysicalSession(currentAtAdmission, incomingTarget)))
    ) {
      state.installBoundSessionBinding(incomingTarget);
      replyBindingSuccess();
      return;
    }

    let callbackTimedOut = false;
    const callbackState = { notifying: false };
    let timeoutHandle: ReturnType<typeof scheduleDeadline> | undefined;
    const cancellation = new AbortController();
    const lifecycleSignal = signal ?? this.executionState?.abortController.signal;
    const callbackSignal =
      lifecycleSignal === undefined
        ? cancellation.signal
        : AbortSignal.any([lifecycleSignal, cancellation.signal]);
    let finishWait!: (outcome: 'timedOut' | 'cancelled') => void;
    const timeout = new Promise<'timedOut' | 'cancelled'>((resolve) => {
      finishWait = resolve;
    });
    const startCallbackTimeout = (): void => {
      if (timeoutHandle !== undefined) timeoutHandle.cancel();
      timeoutHandle = scheduleDeadline(() => {
        callbackTimedOut = true;
        finishWait('timedOut');
      }, this.options.registration.sessionReplacementCallbackTimeoutMs);
    };
    const stopNotification = (): void => {
      if (callbackState.notifying) finishWait('cancelled');
    };
    const turn = spotManager.executeActorTurn(
      state.meshName,
      actor.context.spotId,
      state.actorId,
      async () => {
        const current = state.boundSession;
        const duplicateCallback = actor.onDuplicateBind;
        if (
          duplicateCallback !== undefined &&
          current !== undefined &&
          !samePhysicalSession(current, incomingTarget)
        ) {
          startCallbackTimeout();
          const decision = await duplicateCallback.call(
            actor,
            sessionBindingIdentity(current),
            sessionBindingIdentity(incomingTarget),
            callbackSignal
          );
          if (callbackTimedOut) return;
          if (decision !== undefined && decision.length > 0) {
            if (Buffer.byteLength(decision, 'utf8') > 0xffff) {
              throw new RangeError('Duplicate bind rejection message exceeds Text16 capacity.');
            }
            if (
              record.replyFailure?.(
                RequestResult.Rejected,
                ServiceWireFrameworkErrorCode.requestRejected,
                {
                  kind: 'streamBindRejected',
                  rejectionMessage: decision
                }
              ) !== SubmitResult.Ok
            ) {
              throw new ZLinkConfigurationException(
                `MeshNode Actor binding target '${binding.actor.actorId}' rejection acknowledgement failed.`
              );
            }
            return;
          }
        }
        state.installBoundSessionBinding(incomingTarget);
        replyBindingSuccess();
        if (boundCallback === undefined) return;
        callbackState.notifying = true;
        lifecycleSignal?.addEventListener('abort', stopNotification, { once: true });
        startCallbackTimeout();
        if (lifecycleSignal?.aborted === true) stopNotification();
        await boundCallback.call(actor, sessionBindingIdentity(incomingTarget), callbackSignal);
      }
    );
    try {
      const outcome = await Promise.race([turn.then(() => 'completed' as const), timeout]);
      if (outcome === 'timedOut') {
        const error = createDeadlineExceededError(
          callbackState.notifying
            ? 'Session bound callback timed out.'
            : 'Duplicate bind callback timed out.'
        );
        cancellation.abort(error);
        if (callbackState.notifying) throw error;
        else {
          if (record.replyFailure?.(RequestResult.TimedOut, 0) !== SubmitResult.Ok) {
            throw new ZLinkConfigurationException(
              `MeshNode Actor binding target '${binding.actor.actorId}' timeout acknowledgement failed.`
            );
          }
          void turn.catch((error: unknown) =>
            this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
              `duplicate bind callback '${binding.actor.actorId}'`,
              error
            )
          );
        }
      }
    } catch (error) {
      if (!callbackState.notifying) throw error;
      if (lifecycleSignal?.aborted !== true) {
        this.runtimeOrPreStartErrorSink.reportRuntimeTaskException(
          `session bound callback '${binding.actor.actorId}'`,
          error
        );
      }
    } finally {
      lifecycleSignal?.removeEventListener('abort', stopNotification);
      if (timeoutHandle !== undefined) timeoutHandle.cancel();
    }
  }

  submitLocalMeshRoute(meshName: string, sourceNodeRid: string, parts: readonly MessageLike[]) {
    const state = this.executionState;
    const channelRuntime = this.channelRuntime;
    if (
      state === undefined ||
      channelRuntime === undefined ||
      !this.admission.accepts(meshName, ReceiveKind.NodeSend)
    ) {
      return { status: ZLinkSubmitStatus.Shutdown } as const;
    }
    if (!channelRuntime.canDispatchLocalMeshRoute(meshName)) {
      return { status: ZLinkSubmitStatus.TargetNotFound } as const;
    }
    const claim = this.admission.claim(
      meshName,
      'RouteMesh local node dispatch',
      ReceiveKind.NodeSend
    );
    const ownedParts: RuntimeMessage[] = [];
    try {
      for (const part of parts) {
        ownedParts.push(
          RuntimeMessage.from(
            typeof (part as { data?: unknown }).data === 'function'
              ? (part as { data(): Buffer }).data()
              : part
          )
        );
      }
    } catch (error) {
      for (const part of ownedParts) part.close();
      claim.close();
      throw error;
    }
    try {
      state.taskRunner.runDetached('mesh-node-local-route-dispatch', async () => {
        try {
          const permit = await this.applicationJobQueue.acquire(
            state.abortController.signal,
            'local'
          );
          permit.markApplicationQueued(
            ownedParts.reduce((bytes, part) => bytes + part.data().byteLength, 0)
          );
          await runWithApplicationJobPermit(permit, () =>
            channelRuntime.dispatchLocalMeshRoute(meshName, sourceNodeRid, ownedParts)
          );
        } finally {
          for (const part of ownedParts) part.close();
          claim.close();
        }
      });
    } catch (error) {
      for (const part of ownedParts) part.close();
      claim.close();
      throw error;
    }
    return { status: ZLinkSubmitStatus.Submitted } as const;
  }

  async dispatchMeshSpotRecord(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    admit?: ZLinkMeshDispatchAdmission
  ): Promise<void> {
    if (
      (await this.spotNodeRuntime?.dispatchEntrySpotRecord(meshName, owner, record, admit)) === true
    ) {
      return;
    }
    if (this.spotManager === undefined) {
      throw new ZLinkConfigurationException('MeshNode Spot dispatch requires the Spot manager.');
    }
    await this.spotManager.dispatchMeshSpot(meshName, owner, record, admit);
  }

  createDispatchErrorReporter(errorSink: ZLinkDispatchErrorSink): ZLinkDispatchErrorReporter {
    const existing = this.dispatchErrorReporters.get(errorSink);
    if (existing !== undefined) {
      return existing;
    }
    const reporter = new ZLinkDispatchErrorReporter(this.diagnosticsContext(), this.metrics);
    this.dispatchErrorReporters.set(errorSink, reporter);
    return reporter;
  }

  detachedTaskRunner(): ZLinkDetachedTaskRunner {
    return {
      runDetached: (taskName, callback) => {
        const runner = this.executionState?.taskRunner;
        if (runner !== undefined) {
          runner.runDetached(taskName, () => callback());
          return;
        }
        void callback().catch((error) =>
          this.preStartErrorSink.reportRuntimeTaskException(taskName, error)
        );
      }
    };
  }

  private diagnosticsContext(): ZLinkDiagnosticsContext {
    this.cachedDiagnosticsContext ??= createDiagnosticsContext(
      this.options.registration.dispatch,
      this.options.providerResolver,
      this.messageFlowModeCell,
      this.telemetryLease
    );
    return this.cachedDiagnosticsContext;
  }

  flowCreationEnabled(): boolean {
    const mode =
      this.executionState === undefined
        ? (this.options.registration.dispatch?.diagnostics.messageFlow ?? 'errors')
        : this.messageFlowModeCell.mode;
    return messageFlowTracingEnabled(mode);
  }

  private runLifecycle<T>(operation: () => T): T {
    const current = currentOrCreateFlow('Lifecycle', false);
    const flow =
      current?.flowOrigin === 'Lifecycle'
        ? current
        : createInboundFlow(undefined, 'Lifecycle', this.flowCreationEnabled(), undefined);
    return runWithFlow(flow, operation);
  }

  requireMeshNode(meshName: string | undefined) {
    if (this.spotNodeRuntime === undefined) {
      throw new Error('SPOT node runtime is not started.');
    }
    return this.spotNodeRuntime.requireMeshNode(meshName);
  }

  private ensureLocationRuntime(): ZLinkLocationRuntime | undefined {
    return this.locationOwner.ensureRuntime(this.meshRouters.primaryMeshName());
  }

  createLocationSpotRouteResolver(): ZLinkSpotRouteResolver | undefined {
    if (this.cachedLocationSpotRouteResolver !== undefined) {
      return this.cachedLocationSpotRouteResolver;
    }
    this.ensureLocationRuntime();
    const legacy = this.locationOwner.createSpotRouteResolver(
      this.meshRouters.spotLocationMeshNames(),
      this.meshRouters.spotRouterChannelIdByMesh(),
      (spotId) => this.spotManager?.resolveLocalSpotRoute(spotId)
    );
    const authority = this.locationOwner.currentStores?.locationStore;
    const resolver =
      authority === undefined
        ? legacy
        : new ZLinkAuthoritySpotRouteResolver(
            authority,
            this.meshRouters.spotRouterChannelIdByMesh(),
            legacy,
            this.locationOwner.currentLeaseTracker,
            this.options.registration.locations.options.routeCacheMaxAgeMs,
            undefined,
            () => this.locationOwner.currentRuntime?.isStoreReachable ?? true,
            (storeTime) => {
              const runtime = this.locationOwner.currentRuntime as
                { hasStoreTimeReached?(time: Date): boolean } | undefined;
              return runtime?.hasStoreTimeReached?.(storeTime) ?? false;
            }
          );
    if (resolver instanceof ZLinkAuthoritySpotRouteResolver) {
      this.locationOwner.currentRuntime?.onStoreReplaced(() => resolver.clearCache());
    }
    this.cachedLocationSpotRouteResolver = resolver;
    this.locationOwner.setSpotRouteInvalidator(
      resolver === undefined ? undefined : (spotId) => resolver.invalidate?.(spotId)
    );
    return resolver;
  }

  createActorLocationResolver(): ZLinkStoreLocationResolvers | undefined {
    return this.locationOwner.createActorLocationResolver(this.meshRouters.spotLocationMeshNames());
  }
}

export function hasUnsupportedManualTopology(registration: ZLinkFrameworkRegistration): boolean {
  if (
    [...registration.routeChannelOptions.values()].some(
      (route) => (route.manualConnections?.length ?? 0) > 0
    )
  ) {
    return true;
  }

  for (const node of registration.spotNodes.values()) {
    if (
      (node.router?.manualConnections?.length ?? 0) > 0 ||
      (node.router?.manualPeerConnections?.length ?? 0) > 0
    ) {
      return true;
    }
  }

  for (const channel of registration.channels.values()) {
    if (
      (channel.client?.manualConnections?.length ?? 0) > 0 ||
      (channel.subscriber?.manualConnections?.length ?? 0) > 0
    ) {
      return true;
    }
    if (channel.publisher !== undefined && registration.locations.storeInstance === undefined) {
      return true;
    }
  }

  return false;
}

function samePhysicalSession(
  left: {
    readonly sessionNodeRid?: RoutingId;
    readonly sessionRid?: RoutingId;
    readonly sessionOwnerNodeGeneration?: bigint;
  },
  right: {
    readonly sessionNodeRid?: RoutingId;
    readonly sessionRid?: RoutingId;
    readonly sessionOwnerNodeGeneration?: bigint;
  }
): boolean {
  return (
    left.sessionNodeRid !== undefined &&
    left.sessionRid !== undefined &&
    left.sessionOwnerNodeGeneration !== undefined &&
    right.sessionNodeRid !== undefined &&
    right.sessionRid !== undefined &&
    right.sessionOwnerNodeGeneration !== undefined &&
    routingIdsEqual(left.sessionNodeRid, right.sessionNodeRid) &&
    left.sessionRid === right.sessionRid &&
    left.sessionOwnerNodeGeneration === right.sessionOwnerNodeGeneration
  );
}

function sessionBindingIdentity(value: {
  readonly sessionNodeRid?: RoutingId;
  readonly sessionOwnerNodeGeneration?: bigint;
  readonly bindingGeneration?: bigint;
}): ZLinkSessionBindingIdentity {
  if (
    value.sessionNodeRid === undefined ||
    value.sessionOwnerNodeGeneration === undefined ||
    value.bindingGeneration === undefined
  ) {
    throw new ZLinkConfigurationException('Duplicate bind callback requires a complete identity.');
  }
  return {
    sessionOwnerNodeRid: value.sessionNodeRid,
    sessionOwnerNodeGeneration: value.sessionOwnerNodeGeneration,
    bindingGeneration: value.bindingGeneration
  };
}

function hasConfiguredLocationStore(registration: ZLinkFrameworkRegistration): boolean {
  return registration.locations.storeInstance !== undefined;
}

export function hasExactPeerReadiness(
  descriptors: readonly ZLinkMeshNodeDescriptor[],
  local: {
    readonly routingId: unknown;
    readonly lifecycleGeneration: bigint;
    readonly applicationVersion?: bigint;
    readonly maintenanceWave?: string;
  },
  peers: readonly {
    readonly routingId: unknown | null;
    readonly lifecycleGeneration: bigint;
    readonly state: number;
  }[]
): boolean {
  const replacementDescriptors = descriptors.filter(
    (descriptor) =>
      !(
        routingIdsEqual(descriptor.rid, toBackendRoutingId(local.routingId)) &&
        descriptor.lifecycleGeneration === local.lifecycleGeneration
      ) &&
      descriptor.state === ZLinkFrameworkRuntimeState.Serving &&
      local.applicationVersion !== undefined &&
      descriptor.applicationVersion === local.applicationVersion &&
      descriptor.objectRole === ZLinkObjectRole.Server &&
      (local.maintenanceWave === undefined || descriptor.maintenanceWave !== local.maintenanceWave)
  );
  return (
    replacementDescriptors.length > 0 &&
    replacementDescriptors.some((descriptor) =>
      peers.some(
        (peer) =>
          peer.routingId !== null &&
          routingIdsEqual(toBackendRoutingId(peer.routingId), descriptor.rid) &&
          peer.lifecycleGeneration === descriptor.lifecycleGeneration &&
          peer.state === MeshPeerRuntimeState.Serving
      )
    )
  );
}

export {
  ZLinkDrainingStatePublishError,
  ZLinkRetiringRollbackError,
  ZLinkRouteMeshRuntimeCoordinator
} from './route-mesh-runtime';
export {
  ZLinkRelocationDisabledError,
  ZLinkRelocationStateIncompatibleError
} from './service-relocation-host-runtime';
export {
  ZLinkHostSpotAddressTransport,
  type ZLinkHostSpotAddressTransportOptions
} from './spot-address-transport';
export {
  ZLinkUserSpotCreationCoordinator,
  type ZLinkUserSpotCreationCoordinatorOptions,
  type ZLinkUserSpotCreationRequest,
  type ZLinkUserSpotCreationResult
} from './user-spot-creation-coordinator';

function isObjectHostingSpotNode(
  registration: ZLinkFrameworkRegistration['spotNodes'] extends ReadonlyMap<string, infer T>
    ? T
    : never
): boolean {
  if (resolveSpotNodeObjectRole(registration) === 'server') return true;
  if (registration.objectRole !== undefined) return false;
  return (
    Object.keys(registration.spotFactoryRegistrations ?? {}).length > 0 ||
    Object.keys(registration.instanceSpotFactoryRegistrations ?? {}).length > 0 ||
    Object.keys(registration.actorFactoryRegistrations ?? {}).length > 0
  );
}

function isAbortRequested(signal?: AbortSignal): boolean {
  return signal?.aborted === true;
}

async function waitForPreflightPoll(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted === true) return;
  await new Promise<void>((resolve) => {
    const timer = scheduleDeadline(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, delayMs);
    const onAbort = () => {
      timer.cancel();
      resolve();
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

async function awaitWithDrainSignal(
  operation: Promise<void> | undefined,
  signal: AbortSignal
): Promise<void> {
  if (operation === undefined) return;
  if (signal.aborted) throw signal.reason;
  await new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      reject(signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
    void operation.then(
      () => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      },
      (error) => {
        signal.removeEventListener('abort', onAbort);
        reject(error);
      }
    );
  });
}

function resolveBackendAdapterFactory(internalOptions: unknown): ZLinkBackendAdapterFactory {
  if (
    typeof internalOptions === 'object' &&
    internalOptions !== null &&
    'backendAdapterFactory' in internalOptions
  ) {
    const factory = (
      internalOptions as { readonly backendAdapterFactory?: ZLinkBackendAdapterFactory }
    ).backendAdapterFactory;
    if (factory !== undefined) {
      return factory;
    }
  }
  return new ZLinkNodeBackendAdapterFactory();
}

function resolveStreamPayloadCodec(
  registration: ZLinkFrameworkRegistration
): ZLinkStreamPayloadCodec | undefined {
  const codec = registration.codecs.streamCodecs.values().next().value;
  if (isStreamPayloadCodec(codec)) {
    return codec;
  }
  return undefined;
}

function runtimeStateMetricName(state: ZLinkFrameworkRuntimeState): string {
  switch (state) {
    case ZLinkFrameworkRuntimeState.Preparing:
      return 'preparing';
    case ZLinkFrameworkRuntimeState.Serving:
      return 'serving';
    case ZLinkFrameworkRuntimeState.Relocating:
      return 'relocating';
    case ZLinkFrameworkRuntimeState.Relocated:
      return 'relocated';
    case ZLinkFrameworkRuntimeState.Draining:
      return 'draining';
    case ZLinkFrameworkRuntimeState.Stopped:
      return 'stopped';
    case ZLinkFrameworkRuntimeState.Error:
      return 'error';
  }
}

function relocationModeMetricName(mode: ZLinkFrameworkRelocationMode): string {
  return mode === ZLinkFrameworkRelocationMode.RollingUpdate
    ? 'rolling_update'
    : 'planned_maintenance';
}

function relocationReasonMetricName(reason: ZLinkFrameworkRelocationReason): string {
  switch (reason) {
    case ZLinkFrameworkRelocationReason.None:
      return 'none';
    case ZLinkFrameworkRelocationReason.TargetUnavailable:
      return 'target_unavailable';
    case ZLinkFrameworkRelocationReason.StoreUnavailable:
      return 'store_unavailable';
    case ZLinkFrameworkRelocationReason.RelocationDisabled:
      return 'relocation_disabled';
    case ZLinkFrameworkRelocationReason.StateIncompatible:
      return 'state_incompatible';
    case ZLinkFrameworkRelocationReason.DeadlineExceeded:
      return 'deadline_exceeded';
    case ZLinkFrameworkRelocationReason.RelocationFailed:
      return 'relocation_failed';
    case ZLinkFrameworkRelocationReason.RuntimeNotReady:
      return 'runtime_not_ready';
    case ZLinkFrameworkRelocationReason.ManualTopologyUnsupported:
      return 'manual_topology_unsupported';
    case ZLinkFrameworkRelocationReason.ShutdownRequested:
      return 'shutdown_requested';
    case ZLinkFrameworkRelocationReason.OperationInProgress:
      return 'operation_in_progress';
  }
}

function terminationReasonMetricName(reason: ZLinkFrameworkTerminationReason): string {
  switch (reason) {
    case ZLinkFrameworkTerminationReason.None:
      return 'none';
    case ZLinkFrameworkTerminationReason.DeadlineExceeded:
      return 'deadline_exceeded';
    case ZLinkFrameworkTerminationReason.TeardownFailed:
      return 'teardown_failed';
  }
}

function isStreamPayloadCodec(codec: unknown): codec is ZLinkStreamPayloadCodec {
  return (
    typeof codec === 'object' &&
    codec !== null &&
    typeof (codec as { encode?: unknown }).encode === 'function'
  );
}

function relocationReason(reason: string): ZLinkFrameworkRelocationReason {
  switch (reason) {
    case 'deadline_exceeded':
      return ZLinkFrameworkRelocationReason.DeadlineExceeded;
    case 'store_unavailable':
      return ZLinkFrameworkRelocationReason.StoreUnavailable;
    case 'target_unavailable':
      return ZLinkFrameworkRelocationReason.TargetUnavailable;
    default:
      return ZLinkFrameworkRelocationReason.RelocationFailed;
  }
}

function validateRelocationOptions(
  options: ZLinkFrameworkRelocationOptions | undefined,
  sourceApplicationVersion: bigint
): bigint {
  if (options === undefined) {
    throw new TypeError('Relocation mode is required.');
  }
  const mode = options.mode as number;
  if (
    mode !== ZLinkFrameworkRelocationMode.PlannedMaintenance &&
    mode !== ZLinkFrameworkRelocationMode.RollingUpdate
  ) {
    throw new TypeError('Relocation mode is required.');
  }
  if (options.mode === ZLinkFrameworkRelocationMode.PlannedMaintenance) {
    if (options.targetApplicationVersion !== undefined) {
      throw new TypeError('PlannedMaintenance relocation cannot define targetApplicationVersion.');
    }
    return sourceApplicationVersion;
  }
  if (
    typeof options.targetApplicationVersion !== 'bigint' ||
    options.targetApplicationVersion <= sourceApplicationVersion
  ) {
    throw new TypeError(
      'RollingUpdate relocation requires a targetApplicationVersion greater than the source version.'
    );
  }
  return options.targetApplicationVersion;
}

function blockedRelocation(
  mode: ZLinkFrameworkRelocationMode,
  effectiveTargetApplicationVersion: bigint,
  reason: ZLinkFrameworkRelocationReason
): ZLinkFrameworkRelocationResult {
  return {
    mode,
    effectiveTargetApplicationVersion,
    outcome: ZLinkFrameworkRelocationOutcome.Blocked,
    reason
  };
}

function waitForRuntimeOperation<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return operation;
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const aborted = () => reject(signal.reason);
    signal.addEventListener('abort', aborted, { once: true });
    operation.then(resolve, reject).finally(() => signal.removeEventListener('abort', aborted));
  });
}

function registeredRuntimeStores(
  registration: ZLinkFrameworkRegistration
): ReadonlyMap<{ dispose?(): void | Promise<void> }, StoreProviderLifetime> {
  const store = registration.locations.storeInstance;
  return store === undefined ? new Map() : new Map([[store, new StoreProviderLifetime(store)]]);
}
