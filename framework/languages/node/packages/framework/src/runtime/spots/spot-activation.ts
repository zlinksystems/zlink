import { creationPreparationError } from '../creation-preparation-error';
import type { ApplicationJobOrigin } from '../application-jobs/contracts';
import type { ZLinkActorPacketDelivery } from './spot-actor-packet-dispatch';
import type {
  ActorRef,
  RoutingId,
  Type,
  ZLinkActor,
  ZLinkChannelClient,
  ZLinkFanoutClient,
  ZLinkMessage,
  ZLinkMessageSerializer,
  ZLinkInstanceSpot,
  ZLinkSpot,
  ZLinkSpotCreateResponse,
  ZLinkSpotPublisherClient,
  ZLinkSpotRelocationReadyCall
} from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkRuntimeEventPublisher } from '../diagnostics';
import type {
  ZLinkSpotActorRequestHandlerRegistration,
  ZLinkSpotActorSendHandlerRegistration,
  ZLinkSpotPacketHandlerRegistration,
  ZLinkSpotSubscriptionHandlerRegistration,
  ZLinkSpotTimerHandlerRegistration
} from '../../contracts/Configuration/RegistrationTypes';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotCloseReason,
  ZLinkSpotCreateState,
  ZLinkSpotRelocationCoordinationMode,
  ZLinkUserSpotExecutionMode
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import { createAbortError, isAbortError, throwIfAborted } from '../abort';
import { ZLinkConfigurationException } from '../configuration';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type {
  ZLinkBackendSpot,
  ZLinkBackendSpotNode,
  ZLinkBackendTopicMessage
} from '../backend/contracts';
import { ZLinkDispatchErrorReporter } from '../channels';
import {
  ZLinkSpotActorHandlerRegistryRuntime,
  type ZLinkActorHandoffPrefixAdmission,
  type ZLinkActorHandoffPrefixRecord,
  type ZLinkRemoteBoundSessionTarget
} from '../actors';
import { ZLinkWorkerRuntime } from '../workers';
import { disposeLifecycleHandlers } from '../handlers/handler-instance-scope';
import {
  decodeFrameworkPayloadMessage,
  encodeFrameworkPayloadMessage,
  frameworkPayloadContentType
} from '../messaging/payload-codec';
import { createFreshProviderInstance } from './spot-provider';
import {
  DefaultZLinkSpotOutbound,
  type ZLinkSpotAddressTransport,
  type ZLinkSpotRoutedTransport
} from './spot-outbound';
import {
  applySpotHandlerRegistrations,
  DefaultZLinkInstanceSpotHandlerRegistry,
  DefaultZLinkSpotHandlerRegistry
} from './spot-handler-registry';
import {
  addSpotTimerRegistrations,
  ZLinkSpotTimerRegistry,
  type ZLinkTimerClock,
  type ZLinkTimerRelocationState
} from './spot-timer';
import { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
import { ZLinkSpotSerialExecutor } from './spot-serial-executor';
import { createInstanceSpotContext, createSpotContext } from './spot-context';
import type { ZLinkDetachedTaskRunner } from './spot-actor-join-dispatch';
import { ZLinkSpotActorAdmissionCoordinator } from './spot-actor-admission-coordinator';
import type { ZLinkRouteToActorJoinPrewarm } from './spot-actor-packet-dispatch';
import type { ZLinkActorIngressMembership } from './spot-actor-ingress-admission';
import { createUnavailableRelocationReadyCall, ZLinkSpotActivation } from './spot-activation-state';
import type { ZLinkSpotCreationAttempt } from './spot-activation-registry';
import type { ZLinkSpotLocationClaim } from './spot-location-claim';
import type {
  ZLinkSpotActorHandoffRuntime,
  ZLinkSpotBoundSessionRuntime
} from './spot-runtime-ports';
import type { ZLinkLocalSpotCreateResult } from './spot-manager-internal-contracts';
import {
  invokeSpotClosing,
  withLocalSpotClosingDeadline,
  type ExplicitCloseDeadlineSpec,
  type SpotClosingDeadline
} from './spot-closing';

export interface ZLinkSpotActivationLifecycleOptions {
  readonly timerClock?: ZLinkTimerClock;
  readonly spotTimerHandlers?: readonly ZLinkSpotTimerHandlerRegistration[];
  readonly spotPacketHandlers?: readonly ZLinkSpotPacketHandlerRegistration[];
  readonly spotSubscriptionHandlers?: readonly ZLinkSpotSubscriptionHandlerRegistration[];
  readonly spotActorSendHandlers?: readonly ZLinkSpotActorSendHandlerRegistration[];
  readonly spotActorRequestHandlers?: readonly ZLinkSpotActorRequestHandlerRegistration[];
  readonly nodeRid?: RoutingId;
  readonly nodeRidProvider?: (meshName: string) => RoutingId | undefined;
  readonly actorCountProvider?: (spotId: RoutingId) => number;
  readonly releaseActorMembers?: (meshName: string, spotId: RoutingId) => Promise<void>;
  readonly userSpotExecutionMode?: (
    meshName: string,
    spotType: Type<ZLinkSpot>
  ) => ZLinkUserSpotExecutionMode;
  readonly userSpotRelocationCoordinationMode?: (
    meshName: string,
    spotType: Type<ZLinkSpot>
  ) => ZLinkSpotRelocationCoordinationMode;
  readonly channelClient?: ZLinkChannelClient;
  readonly fanoutClient?: ZLinkFanoutClient;
  readonly spotPublisherClient?: ZLinkSpotPublisherClient;
  readonly routedTransport?: ZLinkSpotRoutedTransport;
  readonly addressTransport?: ZLinkSpotAddressTransport;
  readonly spotRouterChannelIdForMesh?: (meshName: string) => string;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly closeErrorSink?: import('../diagnostics/dispatch-error-port').ZLinkDispatchErrorSink;
  readonly runtimeEventPublisher?: ZLinkRuntimeEventPublisher;
  readonly workerRuntime: ZLinkWorkerRuntime;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly locationClaim: ZLinkSpotLocationClaim;
  readonly createNativeSpot?: (
    meshName: string,
    spotId: RoutingId,
    authority?: ZLinkNativeSpotAuthority
  ) => ZLinkBackendSpot | undefined;
  readonly createTopicMessage?: () => ZLinkBackendTopicMessage;
  readonly nativeSpotNodeProvider?: (meshName: string) => ZLinkBackendSpotNode | undefined;
  readonly actorResolver?: (actorId: string) => ZLinkActor | undefined;
  readonly actorIngressMembership?: ZLinkActorIngressMembership;
  readonly boundSessionRuntime?: ZLinkSpotBoundSessionRuntime;
  readonly actorHandoffRuntime?: ZLinkSpotActorHandoffRuntime;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly statefulExecutionAllowed?: () => boolean;
  readonly defaultRequestTimeoutMs?: number;
  readonly getHostShutdownDeadline?: (meshName: string) => SpotClosingDeadline | undefined;
  readonly leaveActor: (
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal,
    meshName?: string
  ) => Promise<void>;
  /** Starts a context Close request after its calling turn has ended. */
  readonly requestContextClose: (
    activation: ZLinkSpotActivation,
    objectGeneration: bigint,
    signal?: AbortSignal
  ) => Promise<boolean>;
  readonly registerActivation: (
    activation: ZLinkSpotActivation,
    attempt?: ZLinkSpotCreationAttempt
  ) => void | Promise<void>;
  readonly stageActivation?: (
    activation: ZLinkSpotActivation,
    attempt?: ZLinkSpotCreationAttempt
  ) => boolean | void;
  readonly discardActivation?: (activation: ZLinkSpotActivation) => void;
  readonly routeToActorJoinPrewarm?: ZLinkRouteToActorJoinPrewarm;
  readonly releaseExecution?: (activation: ZLinkSpotActivation) => void;
  readonly releaseLocation: (
    activation: ZLinkSpotActivation,
    meshName: string,
    spotId: RoutingId,
    reason: ZLinkSpotCloseReason
  ) => Promise<void>;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
}

export interface ZLinkNativeSpotAuthority {
  readonly objectKind?: 'user_spot' | 'instance_spot';
  readonly stableType: string;
  readonly objectGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
}

interface UserSpotLocationClaim {
  readonly meshName: string;
}

export class ZLinkSpotActivationLifecycle {
  private readonly actorAdmission: ZLinkSpotActorAdmissionCoordinator;
  private readonly cleanupStates = new WeakMap<
    ZLinkSpotActivation,
    {
      closingAttempted: boolean;
      timersDisposed: boolean;
      serialDisposed: boolean;
      handlersDisposed: boolean;
      actorDispatchDisposed: boolean;
      nativeDisposed: boolean;
      locationReleased: boolean;
      inFlight?: Promise<unknown>;
    }
  >();

  constructor(private readonly options: ZLinkSpotActivationLifecycleOptions) {
    if ((options.detachedTaskRunner as unknown) === undefined) {
      throw new ZLinkConfigurationException('Spot activation requires a detached task runner.');
    }
    this.actorAdmission = new ZLinkSpotActorAdmissionCoordinator(options);
  }

  async materializeRelocation<TSpot extends ZLinkSpot | ZLinkInstanceSpot>(
    meshName: string,
    objectKind: 'user_spot' | 'instance_spot',
    stableType: string,
    implementation: Type<TSpot>,
    spotId: RoutingId,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    restoredTimers: readonly ZLinkTimerRelocationState[],
    signal?: AbortSignal
  ): Promise<ZLinkSpotActivation> {
    const executionMode =
      objectKind === 'user_spot'
        ? (this.options.userSpotExecutionMode?.(
            meshName,
            implementation as unknown as Type<ZLinkSpot>
          ) ?? ZLinkUserSpotExecutionMode.SpotWide)
        : ZLinkUserSpotExecutionMode.SpotWide;
    const serial = new ZLinkSpotSerialTurnExecutor(
      executionMode === ZLinkUserSpotExecutionMode.SpotWide,
      spotId
    );
    const serialExecutor = new ZLinkSpotSerialExecutor(serial, executionMode, spotId);
    const actorHandlers = new ZLinkSpotActorHandlerRegistryRuntime();
    const handlers = new DefaultZLinkSpotHandlerRegistry(
      actorHandlers,
      this.options.providerResolver
    );
    applySpotHandlerRegistrations(
      handlers,
      implementation as unknown as Type<ZLinkSpot>,
      objectKind === 'user_spot'
        ? {
            actorSendHandlers: this.options.spotActorSendHandlers,
            actorRequestHandlers: this.options.spotActorRequestHandlers,
            packetHandlers: this.options.spotPacketHandlers,
            subscriptionHandlers: this.options.spotSubscriptionHandlers
          }
        : { packetHandlers: this.options.spotPacketHandlers }
    );
    const timers = new ZLinkSpotTimerRegistry(
      this.options.metrics,
      () => this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined,
      this.options.statefulExecutionAllowed,
      (name, operation) => serialExecutor.executeTimer(name, operation),
      (name) => serialExecutor.isTimerExecuting(name),
      this.options.timerClock
    );
    // Spot timer §1: the source schedule exists before Configure so its
    // registrations reattach to the restored keys.
    timers.stageRelocation(restoredTimers);
    const outbound = new DefaultZLinkSpotOutbound({
      serial,
      channelClient: this.options.channelClient,
      spotPublisherClient: this.options.spotPublisherClient,
      routedTransport: this.options.routedTransport,
      spotRouterChannelIdForMesh: this.options.spotRouterChannelIdForMesh,
      meshName,
      addressTransport: this.options.addressTransport
    });
    const nativeSpot = this.options.createNativeSpot?.(meshName, spotId, {
      objectKind,
      stableType,
      objectGeneration,
      authorityOwnerGeneration
    });
    let instance: TSpot | undefined;
    let activation: ZLinkSpotActivation | undefined;
    const createdInTerm = this.options.admission?.captureExecutionTerm();
    const common = {
      meshName,
      spotId,
      objectGeneration: objectGeneration,
      outbound,
      timers,
      serial,
      getSpot: () => instance as unknown as ZLinkSpot,
      nodeRid: this.options.nodeRid,
      nodeRidProvider: () => this.options.nodeRidProvider?.(meshName),
      providerResolver: this.options.providerResolver,
      runtimeEventPublisher: this.options.runtimeEventPublisher,
      workerRuntime: this.options.workerRuntime,
      close: this.contextClose(objectGeneration, () => activation)
    };
    const context =
      objectKind === 'user_spot'
        ? createSpotContext({
            ...common,
            serialExecutor,
            handlers,
            relocationReady: this.contextRelocationReady(() => activation),
            ensureOperationAllowed: () => activation?.ensureContextOperationAllowed(),
            leaveActor: (actor, contextSignal) =>
              this.options.leaveActor(spotId, actor, contextSignal, meshName)
          })
        : createInstanceSpotContext({
            ...common,
            handlers: new DefaultZLinkInstanceSpotHandlerRegistry(handlers)
          });
    try {
      instance = await createFreshProviderInstance(
        implementation,
        this.options.providerResolver,
        context
      );
      Object.defineProperty(instance, 'context', {
        configurable: true,
        enumerable: false,
        value: context
      });
      activation = new ZLinkSpotActivation({
        meshName,
        spotId,
        domain:
          objectKind === 'user_spot'
            ? {
                kind: 'user',
                objectGeneration,
                executionMode,
                relocationCoordinationMode:
                  this.options.userSpotRelocationCoordinationMode?.(
                    meshName,
                    implementation as unknown as Type<ZLinkSpot>
                  ) ?? ZLinkSpotRelocationCoordinationMode.FrameworkManaged
              }
            : { kind: 'instance', objectGeneration },
        spotType: implementation as unknown as Type<ZLinkSpot>,
        spot: instance as unknown as ZLinkSpot,
        serial,
        serialExecutor,
        timers,
        actorHandlers,
        handlers,
        externalActorCount: () => this.options.actorCountProvider?.(spotId) ?? 0,
        nativeSpot,
        metrics: this.options.metrics,
        createdInTerm
      });
      const staged = activation;
      this.attachMeshDispatch(staged);
      serialExecutor.beginPreparation();
      const configured = instance;
      await serial.postBarrierTurn(() =>
        timers.runRelocationInitialization(async () => {
          await this.configureSpot(staged);
          await addSpotTimerRegistrations(
            timers,
            implementation as unknown as Type<ZLinkSpot>,
            spotId,
            configured as unknown as ZLinkSpot,
            serial,
            { timerHandlers: this.options.spotTimerHandlers },
            {
              providerResolver: this.options.providerResolver,
              runtimeEventPublisher: this.options.runtimeEventPublisher,
              signal
            }
          );
          // Node timer relocation: restored handlers resolve by name among the
          // constructors announced in Configure (addTimer or addTimerHandler).
          await timers.resolveRelocationHandlers(
            handlers
              .snapshot()
              .filter((entry) => entry.kind === 'timer')
              .map((entry) => entry.handlerType),
            (name, periodMs, handlerType) =>
              context.addTimer(name, periodMs, handlerType as never, undefined, signal)
          );
        })
      );
      await this.options.registerActivation(activation);
      return activation;
    } catch (error) {
      const preparation = await Promise.allSettled(
        activation === undefined ? [] : [this.discardPreparation(activation)]
      );
      const cleanup = await Promise.allSettled([
        timers.dispose(),
        ...(instance === undefined
          ? []
          : [disposeLifecycleHandlers(instance, this.options.detachedTaskRunner)]),
        ...(nativeSpot === undefined ? [] : [Promise.resolve().then(() => nativeSpot.dispose())])
      ]);
      const cleanupErrors = [...preparation, ...cleanup]
        .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
        .map((result) => result.reason);
      if (cleanupErrors.length > 0) {
        throw new AggregateError(
          [error, ...cleanupErrors],
          `Spot '${spotId}' relocation materialization cleanup failed.`
        );
      }
      throw error;
    }
  }

  async materializeInstance<TSpot extends ZLinkInstanceSpot>(
    meshName: string,
    instanceType: string,
    implementation: Type<TSpot>,
    spotId: RoutingId,
    objectGeneration: bigint,
    signal?: AbortSignal,
    serialOwner?: ZLinkSpotActivation
  ): Promise<ZLinkSpotActivation> {
    throwIfAborted(signal);
    const serial = serialOwner?.serial ?? new ZLinkSpotSerialTurnExecutor(true, spotId);
    const serialExecutor = new ZLinkSpotSerialExecutor(
      serial,
      ZLinkUserSpotExecutionMode.SpotWide,
      spotId
    );
    const actorHandlers = new ZLinkSpotActorHandlerRegistryRuntime();
    const handlers = new DefaultZLinkSpotHandlerRegistry(
      actorHandlers,
      this.options.providerResolver
    );
    const instanceHandlers = new DefaultZLinkInstanceSpotHandlerRegistry(handlers);
    applySpotHandlerRegistrations(handlers, implementation as unknown as Type<ZLinkSpot>, {
      packetHandlers: this.options.spotPacketHandlers
    });
    const timers = new ZLinkSpotTimerRegistry(
      this.options.metrics,
      () => this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined,
      this.options.statefulExecutionAllowed,
      (name, operation) => serialExecutor.executeTimer(name, operation),
      (name) => serialExecutor.isTimerExecuting(name),
      this.options.timerClock
    );
    const outbound = new DefaultZLinkSpotOutbound({
      serial,
      channelClient: this.options.channelClient,
      spotPublisherClient: this.options.spotPublisherClient,
      routedTransport: this.options.routedTransport,
      spotRouterChannelIdForMesh: this.options.spotRouterChannelIdForMesh,
      meshName,
      addressTransport: this.options.addressTransport
    });
    let instance: TSpot | undefined;
    const createdInTerm = this.options.admission?.captureExecutionTerm();
    const context = createInstanceSpotContext({
      meshName,
      spotId,
      objectGeneration: objectGeneration,
      handlers: instanceHandlers,
      outbound,
      timers,
      serial,
      getSpot: () => instance as unknown as ZLinkSpot,
      nodeRid: this.options.nodeRid,
      nodeRidProvider: () => this.options.nodeRidProvider?.(meshName),
      providerResolver: this.options.providerResolver,
      runtimeEventPublisher: this.options.runtimeEventPublisher,
      workerRuntime: this.options.workerRuntime,
      close: this.contextClose(objectGeneration, () => activation)
    });
    instance = await createFreshProviderInstance(
      implementation,
      this.options.providerResolver,
      context
    );
    Object.defineProperty(instance, 'context', {
      configurable: true,
      enumerable: false,
      value: context
    });
    const activation = new ZLinkSpotActivation({
      meshName,
      spotId,
      domain: { kind: 'instance', objectGeneration },
      spotType: implementation as unknown as Type<ZLinkSpot>,
      spot: instance as unknown as ZLinkSpot,
      serial,
      serialExecutor,
      timers,
      actorHandlers,
      handlers,
      executionBarrier: serialOwner?.executionBarrier,
      externalActorCount: () => this.options.actorCountProvider?.(spotId) ?? 0,
      createdInTerm
    });
    try {
      if (serialOwner === undefined) serialExecutor.beginPreparation();
      await serial.postBarrierTurn(async () => {
        throwIfAborted(signal);
        await instance.configure?.();
        await addSpotTimerRegistrations(
          timers,
          implementation as unknown as Type<ZLinkSpot>,
          spotId,
          instance as unknown as ZLinkSpot,
          serial,
          { timerHandlers: this.options.spotTimerHandlers },
          {
            providerResolver: this.options.providerResolver,
            runtimeEventPublisher: this.options.runtimeEventPublisher,
            signal
          }
        );
        throwIfAborted(signal);
        await instance!.onInitialize?.(signal);
      });
      throwIfAborted(signal);
      await this.options.registerActivation(activation);
      return activation;
    } catch (error) {
      const failure = signal?.aborted === true ? createAbortError() : error;
      const cancelled = isAbortError(failure);
      if (cancelled && serialOwner === undefined) serial.closeAdmission();
      const cleanupErrors: unknown[] = [];
      try {
        await serialExecutor.finishPreparation(async () => {
          const cleanup = await Promise.allSettled([
            timers.dispose(),
            disposeLifecycleHandlers(instance, this.options.detachedTaskRunner)
          ]);
          cleanupErrors.push(
            ...cleanup
              .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
              .map((result) => result.reason)
          );
        });
      } catch (cleanupError) {
        cleanupErrors.push(cleanupError);
      }
      if (cancelled && cleanupErrors.length === 0) throw failure;
      throw new AggregateError(
        [failure, ...cleanupErrors],
        `Instance Spot '${instanceType}' materialization failed for '${String(spotId)}'.`
      );
    }
  }

  async discardInstance(activation: ZLinkSpotActivation, published: boolean): Promise<void> {
    const errors: unknown[] = [];
    try {
      await this.discardPreparation(activation);
    } catch (error) {
      errors.push(error);
    }
    if (published) {
      try {
        await this.invokeClosingAfterWorkers(
          activation,
          activation.meshName,
          ZLinkSpotCloseReason.ExplicitClose
        );
      } catch (error) {
        errors.push(error);
      }
    }
    try {
      await activation.timers.dispose();
    } catch (error) {
      errors.push(error);
    }
    try {
      await activation.serialExecutor.close();
    } catch (error) {
      errors.push(error);
    }
    try {
      await disposeLifecycleHandlers(activation.spot, this.options.detachedTaskRunner);
    } catch (error) {
      errors.push(error);
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) {
      throw new AggregateError(
        errors,
        `Instance Spot '${String(activation.spotId)}' cleanup failed.`
      );
    }
  }

  async create<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    request: ZLinkMessage,
    signal?: AbortSignal,
    authority?: ZLinkNativeSpotAuthority,
    onFactoryStart?: () => void,
    acceptedInTerm?: number,
    attempt?: ZLinkSpotCreationAttempt
  ): Promise<ZLinkLocalSpotCreateResult> {
    throwIfAborted(signal);
    const executionMode =
      this.options.userSpotExecutionMode?.(meshName, spotType) ??
      ZLinkUserSpotExecutionMode.SpotWide;
    const serial = new ZLinkSpotSerialTurnExecutor(
      executionMode === ZLinkUserSpotExecutionMode.SpotWide,
      spotId
    );
    const serialExecutor = new ZLinkSpotSerialExecutor(serial, executionMode, spotId);
    const actorHandlers = new ZLinkSpotActorHandlerRegistryRuntime();
    const handlers = new DefaultZLinkSpotHandlerRegistry(
      actorHandlers,
      this.options.providerResolver
    );
    applySpotHandlerRegistrations(handlers, spotType, {
      actorSendHandlers: this.options.spotActorSendHandlers,
      actorRequestHandlers: this.options.spotActorRequestHandlers,
      packetHandlers: this.options.spotPacketHandlers,
      subscriptionHandlers: this.options.spotSubscriptionHandlers
    });
    const timers = new ZLinkSpotTimerRegistry(
      this.options.metrics,
      () => this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      undefined,
      this.options.statefulExecutionAllowed,
      (name, operation) => serialExecutor.executeTimer(name, operation),
      (name) => serialExecutor.isTimerExecuting(name),
      this.options.timerClock
    );
    let nativeSpot: ZLinkBackendSpot | undefined;
    const outbound = new DefaultZLinkSpotOutbound({
      serial,
      channelClient: this.options.channelClient,
      spotPublisherClient: this.options.spotPublisherClient,
      routedTransport: this.options.routedTransport,
      spotRouterChannelIdForMesh: this.options.spotRouterChannelIdForMesh,
      sourceSpotProvider: () => nativeSpot,
      meshName,
      addressTransport: this.options.addressTransport
    });
    // Core owns the lifecycle generation. Publish the location only after the
    // formal Spot exists, so no synthetic generation can escape into routing.
    nativeSpot = this.options.createNativeSpot?.(meshName, spotId, authority);
    const spotGeneration = nativeSpot?.lifecycleGeneration;
    if (nativeSpot === undefined || spotGeneration === undefined || spotGeneration <= 0n) {
      await nativeSpot?.dispose();
      if (!this.options.locationClaim.enabled) {
        const unclaimed = { claimed: true as const, meshName: '' };
        return await this.createWithoutNativeSpot(
          meshName,
          spotType,
          spotId,
          request,
          serial,
          serialExecutor,
          actorHandlers,
          handlers,
          timers,
          outbound,
          unclaimed,
          executionMode,
          authority?.objectGeneration ?? 0n,
          signal,
          onFactoryStart,
          acceptedInTerm,
          attempt
        );
      }
      throw new ZLinkConfigurationException('Core Spot lifecycle generation is not available.');
    }
    // The canonical reservation owns visibility until its Ready publication.
    const locationClaim =
      authority === undefined
        ? await this.options.locationClaim.claimUserSpot(
            meshName,
            spotId,
            spotType.name,
            spotGeneration
          )
        : { claimed: true as const, meshName };
    if (!locationClaim.claimed) {
      await nativeSpot.dispose();
      return { spotId, state: ZLinkSpotCreateState.Existing };
    }

    let spot: ZLinkSpot | undefined;
    let activation: ZLinkSpotActivation | undefined;
    let lifecycleStarted = false;
    const createdInTerm = acceptedInTerm ?? this.options.admission?.captureExecutionTerm();
    const context = createSpotContext({
      serialExecutor,
      meshName,
      spotId,
      objectGeneration: spotGeneration,
      handlers,
      outbound,
      timers,
      serial,
      getSpot: () => spot,
      nodeRid: this.options.nodeRid,
      nodeRidProvider: () => this.options.nodeRidProvider?.(meshName),
      providerResolver: this.options.providerResolver,
      runtimeEventPublisher: this.options.runtimeEventPublisher,
      workerRuntime: this.options.workerRuntime,
      relocationReady: this.contextRelocationReady(() => activation),
      ensureOperationAllowed: () => activation?.ensureContextOperationAllowed(),
      leaveActor: (actor, contextSignal) =>
        this.options.leaveActor(spotId, actor, contextSignal, meshName),
      close: this.contextClose(spotGeneration, () => activation)
    });
    try {
      await this.options.admission?.waitForExecutionTerm(createdInTerm, signal);
      onFactoryStart?.();
      spot = await createFreshProviderInstance(spotType, this.options.providerResolver, context);
      if (
        attempt?.isDiscarded === true ||
        this.options.admission?.checkExecutionTerm(createdInTerm) === 'lost'
      ) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          `Spot '${String(spotId)}' execution authority was discarded during creation.`
        );
      }
      throwIfAborted(signal);
      Object.defineProperty(spot, 'context', {
        configurable: true,
        enumerable: false,
        value: context
      });

      // getOrCreateSpot registers the native Spot under this rid so core routes
      // actor-join admission requests to it (createSpot alone does not register).
      activation = new ZLinkSpotActivation({
        meshName,
        spotId,
        domain: {
          kind: 'user',
          objectGeneration: spotGeneration,
          executionMode,
          relocationCoordinationMode:
            this.options.userSpotRelocationCoordinationMode?.(meshName, spotType) ??
            ZLinkSpotRelocationCoordinationMode.FrameworkManaged
        },
        spotType,
        spot,
        serial,
        serialExecutor,
        timers,
        actorHandlers,
        handlers,
        externalActorCount: () => this.options.actorCountProvider?.(spotId) ?? 0,
        nativeSpot,
        metrics: this.options.metrics,
        createdInTerm
      });
      this.attachMeshDispatch(activation);
      lifecycleStarted = true;
      return await this.runCreateLifecycle(
        activation,
        spotType,
        request,
        locationClaim,
        signal,
        onFactoryStart !== undefined,
        attempt
      );
    } catch (error) {
      const cleanupErrors: unknown[] = [];
      try {
        if (activation !== undefined) {
          if (!lifecycleStarted)
            await this.cleanupActivation(activation, locationClaim.meshName, false);
        } else {
          const partialCleanup = await Promise.allSettled([
            timers.dispose(),
            ...(spot === undefined
              ? []
              : [disposeLifecycleHandlers(spot, this.options.detachedTaskRunner)]),
            Promise.resolve().then(() => nativeSpot.dispose()),
            Promise.resolve().then(() =>
              this.options.locationClaim.release(locationClaim.meshName, spotId)
            )
          ]);
          const partialErrors = partialCleanup
            .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
            .map((result) => result.reason);
          if (partialErrors.length === 1) throw partialErrors[0];
          if (partialErrors.length > 1) {
            throw new AggregateError(
              partialErrors,
              `Spot '${spotId}' partial creation cleanup failed.`
            );
          }
        }
      } catch (cleanupError) {
        cleanupErrors.push(cleanupError);
      }
      const failure =
        cleanupErrors.length === 0
          ? error
          : new AggregateError(
              [error, ...cleanupErrors],
              `Spot '${spotId}' creation cleanup failed.`
            );
      if (onFactoryStart !== undefined && spot !== undefined && !lifecycleStarted) {
        throw creationPreparationError(failure);
      }
      throw failure;
    }
  }

  private async createWithoutNativeSpot<TSpot extends ZLinkSpot>(
    meshName: string,
    spotType: Type<TSpot>,
    spotId: RoutingId,
    request: ZLinkMessage,
    serial: ZLinkSpotSerialTurnExecutor,
    serialExecutor: ZLinkSpotSerialExecutor,
    actorHandlers: ZLinkSpotActorHandlerRegistryRuntime,
    handlers: DefaultZLinkSpotHandlerRegistry,
    timers: ZLinkSpotTimerRegistry,
    outbound: DefaultZLinkSpotOutbound,
    locationClaim: UserSpotLocationClaim,
    executionMode: ZLinkUserSpotExecutionMode,
    objectGeneration: bigint,
    signal?: AbortSignal,
    onFactoryStart?: () => void,
    acceptedInTerm?: number,
    attempt?: ZLinkSpotCreationAttempt
  ): Promise<ZLinkLocalSpotCreateResult> {
    let spot: ZLinkSpot | undefined;
    let activation: ZLinkSpotActivation | undefined;
    const createdInTerm = acceptedInTerm ?? this.options.admission?.captureExecutionTerm();
    const context = createSpotContext({
      serialExecutor,
      meshName,
      spotId,
      objectGeneration: objectGeneration,
      handlers,
      outbound,
      timers,
      serial,
      getSpot: () => spot,
      nodeRid: this.options.nodeRid,
      nodeRidProvider: () => this.options.nodeRidProvider?.(meshName),
      providerResolver: this.options.providerResolver,
      runtimeEventPublisher: this.options.runtimeEventPublisher,
      workerRuntime: this.options.workerRuntime,
      relocationReady: this.contextRelocationReady(() => activation),
      ensureOperationAllowed: () => activation?.ensureContextOperationAllowed(),
      leaveActor: (actor, contextSignal) =>
        this.options.leaveActor(spotId, actor, contextSignal, meshName),
      close: this.contextClose(objectGeneration, () => activation)
    });
    await this.options.admission?.waitForExecutionTerm(createdInTerm, signal);
    onFactoryStart?.();
    spot = await createFreshProviderInstance(spotType, this.options.providerResolver, context);
    if (
      attempt?.isDiscarded === true ||
      this.options.admission?.checkExecutionTerm(createdInTerm) === 'lost'
    ) {
      await Promise.allSettled([
        timers.dispose(),
        disposeLifecycleHandlers(spot, this.options.detachedTaskRunner)
      ]);
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Spot '${String(spotId)}' execution authority was discarded during creation.`
      );
    }
    if (signal?.aborted === true) {
      await Promise.allSettled([
        timers.dispose(),
        disposeLifecycleHandlers(spot, this.options.detachedTaskRunner)
      ]);
      throwIfAborted(signal);
    }
    Object.defineProperty(spot, 'context', {
      configurable: true,
      enumerable: false,
      value: context
    });
    activation = new ZLinkSpotActivation({
      meshName,
      spotId,
      domain: {
        kind: 'user',
        objectGeneration,
        executionMode,
        relocationCoordinationMode:
          this.options.userSpotRelocationCoordinationMode?.(meshName, spotType) ??
          ZLinkSpotRelocationCoordinationMode.FrameworkManaged
      },
      spotType,
      spot,
      serial,
      serialExecutor,
      timers,
      actorHandlers,
      handlers,
      externalActorCount: () => this.options.actorCountProvider?.(spotId) ?? 0,
      metrics: this.options.metrics,
      createdInTerm
    });
    return await this.runCreateLifecycle(
      activation,
      spotType,
      request,
      locationClaim,
      signal,
      onFactoryStart !== undefined,
      attempt
    );
  }

  private contextRelocationReady(
    activationProvider: () => ZLinkSpotActivation | undefined
  ): () => ZLinkSpotRelocationReadyCall {
    return () => {
      const activation = activationProvider();
      if (activation === undefined) {
        return createUnavailableRelocationReadyCall(
          'Spot relocation readiness is unavailable before activation.'
        );
      }
      return activation.relocationReadyCall();
    };
  }

  private contextClose(
    objectGeneration: bigint,
    activationProvider: () => ZLinkSpotActivation | undefined
  ): (signal?: AbortSignal) => Promise<boolean> {
    return (signal) => {
      const activation = activationProvider();
      if (activation === undefined) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.InvalidOperation,
          'Spot context Close requires its active generation.'
        );
      }
      return this.options.requestContextClose(activation, objectGeneration, signal);
    };
  }

  async sealForClose(
    activation: ZLinkSpotActivation,
    seal: import('../execution').ZLinkExecutionBarrierSeal,
    signal?: AbortSignal
  ): Promise<void> {
    await activation.waitForExecutionQuiescence(seal, signal);
    if (!activation.commitExecutionSeal(seal)) {
      throw new Error(`Spot '${String(activation.spotId)}' close seal is stale.`);
    }
  }

  /** Returns the OnClosing failure, which cleanup records and does not rethrow. */
  async cleanupClosedActivation(
    activation: ZLinkSpotActivation,
    reason = ZLinkSpotCloseReason.ExplicitClose,
    deadline?: SpotClosingDeadline,
    explicitCloseDeadline?: ExplicitCloseDeadlineSpec
  ): Promise<unknown> {
    return await this.cleanupActivation(
      activation,
      activation.meshName,
      true,
      undefined,
      reason,
      deadline,
      true,
      explicitCloseDeadline
    );
  }

  async cleanupFailedIncarnation(activation: ZLinkSpotActivation): Promise<void> {
    await this.cleanupActivation(
      activation,
      activation.meshName,
      false,
      undefined,
      ZLinkSpotCloseReason.ExplicitClose,
      undefined,
      !activation.serialExecutor.isPreparing
    );
  }

  dispatchActorDelivery(
    activation: ZLinkSpotActivation,
    delivery: ZLinkActorPacketDelivery,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation
  ): Promise<unknown> {
    return this.actorAdmission.dispatchActorDelivery(activation, delivery, preparation);
  }

  /** @internal Dispatches a held Actor record after its handoff owner releases it. */
  dispatchActorPacketDirect(
    origin: ApplicationJobOrigin,
    activation: ZLinkSpotActivation,
    actorId: string,
    parts: readonly Message[],
    returnResponse = false,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef
  ): Promise<unknown> {
    return this.actorAdmission.dispatchActorPacketDirect(
      origin,
      activation,
      actorId,
      parts,
      returnResponse,
      remoteBoundSessionTarget,
      fallbackActorRef
    );
  }

  /** @internal Atomically restores one durable Actor packet prefix. */
  admitActorPacketPrefix(
    activation: ZLinkSpotActivation,
    actorId: string,
    records: readonly ZLinkActorHandoffPrefixRecord[]
  ): ZLinkActorHandoffPrefixAdmission {
    return this.actorAdmission.admitActorPacketPrefix(activation, actorId, records);
  }

  /** Creation and relocation both connect a User Spot to the mesh here. */
  private attachMeshDispatch(activation: ZLinkSpotActivation): void {
    if (activation.domain.kind !== 'user') return;
    activation.actorDispatch = this.actorAdmission.attachNativeActorJoinDispatch(
      activation,
      activation.nativeSpot
    );
  }

  /** Creation and relocation both register a Spot's handlers here; each opens the subscriptions. */
  private async configureSpot(activation: ZLinkSpotActivation): Promise<void> {
    await activation.spot.configure?.();
    activation.actorDispatch?.configureHandlers(activation.handlers.snapshot());
  }

  private async runCreateLifecycle<TSpot extends ZLinkSpot>(
    activation: ZLinkSpotActivation,
    spotType: Type<TSpot>,
    request: ZLinkMessage,
    locationClaim: UserSpotLocationClaim,
    signal: AbortSignal | undefined,
    reserved: boolean,
    attempt?: ZLinkSpotCreationAttempt
  ): Promise<ZLinkLocalSpotCreateResult> {
    const application = { running: false };
    try {
      activation.serialExecutor.beginPreparation();
      if (this.options.stageActivation?.(activation, attempt) === false) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          `Spot '${String(activation.spotId)}' execution authority was discarded during creation.`
        );
      }
      const checkCreation = () => {
        throwIfAborted(signal);
        if (
          attempt?.isDiscarded === true ||
          this.options.admission?.checkExecutionTerm(activation.createdInTerm) === 'lost'
        ) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            `Spot '${String(activation.spotId)}' lost execution authority during creation.`
          );
        }
      };
      let createResponse: ZLinkSpotCreateResponse | undefined;
      await activation.serial.postBarrierTurn(async () => {
        checkCreation();
        application.running = true;
        await this.configureSpot(activation);
        application.running = false;
        activation.actorDispatch?.openSubscriptions();
        await addSpotTimerRegistrations(
          activation.timers,
          spotType,
          activation.spotId,
          activation.spot,
          activation.serial,
          { timerHandlers: this.options.spotTimerHandlers },
          {
            providerResolver: this.options.providerResolver,
            runtimeEventPublisher: this.options.runtimeEventPublisher,
            signal
          }
        );
        checkCreation();
        const onCreate = activation.spot.onCreate;
        if (onCreate !== undefined) {
          application.running = true;
          createResponse = await onCreate.call(activation.spot, request, signal);
          application.running = false;
        }
        if (createResponse?.accepted === false) {
          return;
        }
        checkCreation();
        application.running = true;
        await activation.spot.onInitialize?.(signal);
        application.running = false;
      });
      throwIfAborted(signal);
      if (createResponse?.accepted === false) {
        await this.cleanupActivation(activation, locationClaim.meshName, false);
        return {
          spotId: activation.spotId,
          state: ZLinkSpotCreateState.Rejected,
          reply: this.decodeCreateReply(createResponse.reply)
        };
      }
      await this.options.admission?.waitForExecutionTerm(activation.createdInTerm, signal);
      await this.options.registerActivation(activation, attempt);
      return {
        spotId: activation.spotId,
        state: ZLinkSpotCreateState.Created,
        reply: this.decodeCreateReply(createResponse?.reply)
      };
    } catch (error) {
      let failure = signal?.aborted === true ? createAbortError() : error;
      const cancelled = isAbortError(failure);
      if (cancelled) activation.serial.closeAdmission();
      try {
        await this.cleanupActivation(activation, locationClaim.meshName, false);
      } catch (cleanupError) {
        failure = new AggregateError(
          [failure, cleanupError],
          `Spot '${activation.spotId}' creation cleanup failed.`
        );
      }
      if (reserved && !application.running) throw creationPreparationError(failure);
      throw failure;
    }
  }

  async discard(activation: ZLinkSpotActivation): Promise<void> {
    const state = this.cleanupStates.get(activation) ?? {
      closingAttempted: false,
      timersDisposed: false,
      serialDisposed: false,
      handlersDisposed: false,
      actorDispatchDisposed: false,
      nativeDisposed: false,
      locationReleased: false
    };
    this.cleanupStates.set(activation, state);
    activation.serial.closeAdmission();
    await this.runCleanup(
      activation,
      activation.meshName,
      false,
      ZLinkSpotCloseReason.ExplicitClose,
      state
    );
  }

  private async cleanupActivation(
    activation: ZLinkSpotActivation,
    locationMeshName: string,
    notifyClosing: boolean,
    signal?: AbortSignal,
    reason = ZLinkSpotCloseReason.ExplicitClose,
    deadline?: SpotClosingDeadline,
    owningLifecycle = false,
    explicitCloseDeadline?: ExplicitCloseDeadlineSpec
  ): Promise<unknown> {
    throwIfAborted(signal);
    const state = this.cleanupStates.get(activation) ?? {
      closingAttempted: false,
      timersDisposed: false,
      serialDisposed: false,
      handlersDisposed: false,
      actorDispatchDisposed: false,
      nativeDisposed: false,
      locationReleased: false
    };
    this.cleanupStates.set(activation, state);
    if (state.inFlight !== undefined) return await state.inFlight;
    let result: unknown;
    const cleanup = async (ownsLifecycle: boolean) => {
      try {
        result = await this.runCleanup(
          activation,
          locationMeshName,
          notifyClosing,
          reason,
          state,
          deadline,
          ownsLifecycle,
          explicitCloseDeadline
        );
        if (
          !state.locationReleased &&
          // Spot messaging §7 step 3: an Instance Spot's ExplicitClose releases its authority
          // through the Close operation's Closing fence; a User Spot still releases its location.
          !(
            ownsLifecycle &&
            reason === ZLinkSpotCloseReason.ExplicitClose &&
            activation.domain.kind === 'instance'
          ) &&
          state.timersDisposed &&
          state.serialDisposed &&
          state.handlersDisposed &&
          state.actorDispatchDisposed &&
          state.nativeDisposed
        ) {
          await this.options.releaseLocation(
            activation,
            locationMeshName,
            activation.spotId,
            reason
          );
          state.locationReleased = true;
        }
      } finally {
        if (activation.serialExecutor.isPreparing) {
          activation.serial.closeAdmission();
          // The receive pump releases retained payloads when these records finish.
          activation.serial.visitPendingApplication((record) => {
            record.operation = () => undefined;
          });
          this.options.discardActivation?.(activation);
        }
      }
    };
    state.inFlight = (
      !owningLifecycle && activation.serialExecutor.isPreparing
        ? activation.serialExecutor.finishPreparation(() => cleanup(true))
        : cleanup(owningLifecycle)
    )
      .then(() => result)
      .finally(() => {
        state.inFlight = undefined;
      });
    return await state.inFlight;
  }

  async discardPreparation(activation: ZLinkSpotActivation): Promise<void> {
    if (!activation.serialExecutor.isPreparing) return;
    // Clear timer generations before opening admission, so an already due
    // dispatch can finish without invoking application code.
    await activation.serialExecutor.finishPreparation(() => activation.timers.dispose());
  }

  private async invokeClosingAfterWorkers(
    activation: ZLinkSpotActivation,
    locationMeshName: string,
    reason: ZLinkSpotCloseReason,
    deadline?: SpotClosingDeadline,
    explicitCloseDeadline?: ExplicitCloseDeadlineSpec
  ): Promise<void> {
    // Wait outside postBarrierTurn so the Spot's serial turn/gate is not held
    // while workers finish. Re-check inside the turn in case a late submission
    // arrived between drain completion and entering the closing turn.
    let waitedForWorkers = false;
    let completed = false;
    while (!completed) {
      while (activation.serial.workers.hasRunning) {
        waitedForWorkers = true;
        await activation.serial.workers.drain();
      }
      completed = await activation.serial.postBarrierTurn(async () => {
        if (activation.serial.workers.hasRunning) {
          waitedForWorkers = true;
          return false;
        }
        const onClosing = activation.spot.onClosing?.bind(activation.spot);
        const hostShutdownDeadline =
          reason === ZLinkSpotCloseReason.HostShutdown
            ? deadline
            : this.options.getHostShutdownDeadline?.(locationMeshName);
        if (hostShutdownDeadline !== undefined) {
          await invokeSpotClosing(onClosing, reason, hostShutdownDeadline, true);
        } else if (deadline !== undefined) {
          await invokeSpotClosing(onClosing, reason, deadline);
        } else {
          await withLocalSpotClosingDeadline(
            (closingDeadline) => invokeSpotClosing(onClosing, reason, closingDeadline),
            explicitCloseDeadline?.timeoutMs ?? this.options.defaultRequestTimeoutMs,
            waitedForWorkers ? undefined : explicitCloseDeadline?.queuedWallTime
          );
        }
        return true;
      });
    }
  }

  private async runCleanup(
    activation: ZLinkSpotActivation,
    locationMeshName: string,
    notifyClosing: boolean,
    reason: ZLinkSpotCloseReason,
    state: {
      closingAttempted: boolean;
      timersDisposed: boolean;
      serialDisposed: boolean;
      handlersDisposed: boolean;
      actorDispatchDisposed: boolean;
      nativeDisposed: boolean;
      locationReleased: boolean;
    },
    deadline?: SpotClosingDeadline,
    owningLifecycle = false,
    explicitCloseDeadline?: ExplicitCloseDeadlineSpec
  ): Promise<unknown> {
    const errors: unknown[] = [];
    let closingFailure: unknown;
    const cleanup = async (operation: () => Promise<void> | void, completed: () => void) => {
      try {
        await operation();
        completed();
      } catch (error) {
        errors.push(error);
      }
    };
    if (notifyClosing && !state.closingAttempted) {
      state.closingAttempted = true;
      try {
        // OnClosing is user code: it runs as a Framework turn through the
        // execution gate while the Close lifecycle item keeps its FIFO slot.
        await this.invokeClosingAfterWorkers(
          activation,
          locationMeshName,
          reason,
          deadline,
          explicitCloseDeadline
        );
      } catch (error) {
        // An OnClosing failure is diagnostic and cleanup continues. It is
        // returned so host shutdown can classify its teardown outcome.
        if (reason !== ZLinkSpotCloseReason.HostShutdown) {
          this.options.closeErrorSink?.reportRuntimeTaskException(
            `spot ${String(activation.spotId)} onClosing`,
            error
          );
        }
        closingFailure = error;
      }
    }
    if (!state.timersDisposed) {
      await cleanup(
        () => activation.timers.dispose(),
        () => {
          state.timersDisposed = true;
        }
      );
    }
    if (!state.serialDisposed && state.timersDisposed) {
      await cleanup(
        () =>
          owningLifecycle
            ? activation.serialExecutor.closeChildren()
            : activation.serialExecutor.close(),
        () => {
          state.serialDisposed = true;
        }
      );
    }
    if (!state.handlersDisposed) {
      await cleanup(
        () => disposeLifecycleHandlers(activation.spot, this.options.detachedTaskRunner),
        () => {
          state.handlersDisposed = true;
          this.options.releaseExecution?.(activation);
        }
      );
    }
    if (!state.actorDispatchDisposed) {
      await cleanup(
        () => activation.actorDispatch?.dispose(),
        () => {
          state.actorDispatchDisposed = true;
        }
      );
    }
    if (!state.nativeDisposed) {
      await cleanup(
        async () => {
          if (reason === ZLinkSpotCloseReason.HostShutdown || activation.isRelocated) {
            await this.options.releaseActorMembers?.(locationMeshName, activation.spotId);
          }
          await activation.nativeSpot?.dispose();
        },
        () => {
          state.nativeDisposed = true;
        }
      );
    }

    if (errors.length > 0) {
      if (closingFailure !== undefined) errors.unshift(closingFailure);
      if (errors.length === 1) throw errors[0];
      throw new AggregateError(errors, `Spot '${activation.spotId}' cleanup failed.`);
    }
    return closingFailure;
  }

  private decodeCreateReply(reply: unknown): unknown {
    if (reply === undefined) {
      return undefined;
    }
    const message = encodeFrameworkPayloadMessage(reply, this.options.messageSerializers);
    try {
      return decodeFrameworkPayloadMessage(
        message,
        this.options.messageSerializers,
        undefined,
        frameworkPayloadContentType(message)
      );
    } finally {
      message.close();
    }
  }
}
