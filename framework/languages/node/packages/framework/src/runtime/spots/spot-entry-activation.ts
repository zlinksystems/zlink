import type { ServiceMetadataWire } from '../foundation/service-metadata-codec';
import { creationPreparationError } from '../creation-preparation-error';
import { dispatchActorPacketInMailbox } from './spot-actor-admission-coordinator';
import { currentApplicationJobOrigin } from '../application-jobs/application-job-queue-scope';
import type {
  ActorRef,
  RoutingId,
  Type,
  ZLinkActor,
  ZLinkActorCreateResponse,
  ZLinkChannelClient,
  ZLinkEntrySpot,
  ZLinkEntrySpotContext,
  ZLinkFanoutClient,
  ZLinkMessage,
  ZLinkMessageSerializer,
  ZLinkSpot,
  ZLinkSpotPublisherClient
} from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type { ZLinkRuntimeEventPublisher } from '../diagnostics';
import { ZLinkSpotCloseReason, ZLinkUserSpotExecutionMode } from '../../contracts';
import type {
  ZLinkEntrySpotActorRequestHandlerRegistration,
  ZLinkEntrySpotActorSendHandlerRegistration,
  ZLinkEntrySpotPacketHandlerRegistration,
  ZLinkEntrySpotSubscriptionHandlerRegistration,
  ZLinkEntrySpotTimerHandlerRegistration
} from '../../contracts/Configuration/RegistrationTypes';
import type { Message } from '../../contracts/Common/Message';
import { throwIfAborted } from '../abort';
import { routingIdsEqual } from '../routing-id';
import { ZLinkSpotActorHandlerRegistryRuntime } from '../actors';
import type {
  ZLinkBackendActorRecvInfo,
  ZLinkBackendSpot,
  ZLinkBackendSpotNode,
  ZLinkBackendTopicMessage
} from '../backend/contracts';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { ZLinkConfigurationException } from '../configuration';
import { ZLinkExecutionBarrier } from '../execution';
import { ZLinkWorkerRuntime } from '../workers';
import { disposeLifecycleHandlers } from '../handlers/handler-instance-scope';
import {
  sessionDisconnectReply,
  ZLinkSpotActorPacketDispatch,
  type ZLinkActorPacketDelivery
} from './spot-actor-packet-dispatch';
import {
  ZLinkSpotActorJoinDispatch,
  type ZLinkDetachedTaskRunner
} from './spot-actor-join-dispatch';
import {
  applyEntrySpotHandlerRegistrations,
  DefaultZLinkSpotHandlerRegistry
} from './spot-handler-registry';
import {
  DefaultZLinkSpotOutbound,
  type ZLinkSpotAddressTransport,
  type ZLinkSpotRoutedTransport
} from './spot-outbound';
import { createFreshProviderInstance } from './spot-provider';
import { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
import { ZLinkSpotSerialExecutor } from './spot-serial-executor';
import {
  invokeSpotClosing,
  withLocalSpotClosingDeadline,
  type SpotClosingDeadline
} from './spot-closing';
import { addEntrySpotTimerRegistrations, ZLinkSpotTimerRegistry } from './spot-timer';
import { createEntrySpotContext } from './spot-context';
import { ZLinkRoutedSpotPacketDispatch } from './spot-routed-spot-packet-dispatch';
import type { RequestResult } from '../backend/runtime-values';
import {
  replayActorHandoffBacklog,
  type ZLinkActorHandoffPacket,
  type ZLinkActorHandoffResult
} from '../actors/actor-handoff';
import type {
  ZLinkEntryActorRuntime,
  ZLinkSpotActorHandoffRuntime,
  ZLinkSpotBoundSessionRuntime
} from './spot-runtime-ports';

interface ZLinkEntrySpotActivationOptions {
  readonly admission?: import('../admission').ZLinkRuntimeAdmissionGate;
  readonly entrySpotType: Type<ZLinkEntrySpot>;
  readonly timerHandlers?: readonly ZLinkEntrySpotTimerHandlerRegistration[];
  readonly packetHandlers?: readonly ZLinkEntrySpotPacketHandlerRegistration[];
  readonly subscriptionHandlers?: readonly ZLinkEntrySpotSubscriptionHandlerRegistration[];
  readonly actorSendHandlers?: readonly ZLinkEntrySpotActorSendHandlerRegistration[];
  readonly actorRequestHandlers?: readonly ZLinkEntrySpotActorRequestHandlerRegistration[];
  readonly nativeSpot: ZLinkBackendSpot;
  readonly nativeNode: ZLinkBackendSpotNode;
  readonly createTopicMessage: () => ZLinkBackendTopicMessage;
  readonly nodeRid: RoutingId;
  readonly spotNodeName: string;
  readonly channelClient?: ZLinkChannelClient;
  readonly fanoutClient?: ZLinkFanoutClient;
  readonly spotPublisherClient?: ZLinkSpotPublisherClient;
  readonly routedTransport?: ZLinkSpotRoutedTransport;
  readonly addressTransport?: ZLinkSpotAddressTransport;
  readonly spotRouterChannelIdForMesh?: (meshName: string) => string;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly runtimeEventPublisher?: ZLinkRuntimeEventPublisher;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly workerRuntime?: ZLinkWorkerRuntime;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly entryActorRuntime?: ZLinkEntryActorRuntime;
  readonly boundSessionRuntime?: ZLinkSpotBoundSessionRuntime;
  readonly actorHandoffRuntime?: ZLinkSpotActorHandoffRuntime;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
}

export class ZLinkEntrySpotActivation {
  private readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly spotSerialExecutor: ZLinkSpotSerialExecutor;
  private readonly timers: ZLinkSpotTimerRegistry;
  private readonly actorHandlers = new ZLinkSpotActorHandlerRegistryRuntime();
  private readonly handlers: DefaultZLinkSpotHandlerRegistry;
  private readonly outbound: DefaultZLinkSpotOutbound;
  readonly workerRuntime: ZLinkWorkerRuntime;
  private readonly packetDispatch: ZLinkRoutedSpotPacketDispatch;
  private readonly actorPacketDispatch: ZLinkSpotActorPacketDispatch;
  private initialized = false;
  private disposed = false;
  private actorDispatch?: ZLinkSpotActorJoinDispatch;

  entrySpot: ZLinkEntrySpot;
  readonly context: ZLinkEntrySpotContext;

  constructor(private readonly options: ZLinkEntrySpotActivationOptions) {
    if ((options.detachedTaskRunner as unknown) === undefined) {
      throw new ZLinkConfigurationException(
        'Entry Spot activation requires a detached task runner.'
      );
    }
    this.handlers = new DefaultZLinkSpotHandlerRegistry(
      this.actorHandlers,
      options.providerResolver
    );
    this.serial = new ZLinkSpotSerialTurnExecutor(false, options.nativeSpot.routingId);
    this.spotSerialExecutor = new ZLinkSpotSerialExecutor(
      this.serial,
      ZLinkUserSpotExecutionMode.PerActor,
      options.nativeSpot.routingId
    );
    const executionAllowed = {
      executionFailure: () => options.admission!.executionFailure(),
      executionDecision: (owner: object | undefined, wake?: () => void) =>
        // Entry Spot has no authority of its own: check only host open state (§5.1).
        owner === undefined || owner === this.entrySpot
          ? options.admission?.executionDecision(undefined, wake)
          : options.admission?.executionDecision(owner, wake)
    };
    this.spotSerialExecutor.setActorExecutionPolicy(
      () => executionAllowed,
      (actorId) => options.entryActorRuntime?.resolveActor(actorId)
    );
    const executionBarrier = new ZLinkExecutionBarrier();
    executionBarrier.setExecutionPolicy(
      () => executionAllowed,
      () => this.entrySpot
    );
    this.spotSerialExecutor.setExecutionBarrier(executionBarrier);
    // Entry Spot lifecycle, timers and detached continuations use this serial
    // executor. Actor packets use the target actor mailbox.
    this.outbound = new DefaultZLinkSpotOutbound({
      serial: this.serial,
      channelClient: options.channelClient,
      spotPublisherClient: options.spotPublisherClient,
      routedTransport: options.routedTransport,
      addressTransport: options.addressTransport,
      spotRouterChannelIdForMesh: options.spotRouterChannelIdForMesh,
      meshName: options.spotNodeName
    });
    this.timers = new ZLinkSpotTimerRegistry(
      options.metrics,
      () => options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    this.timers.setExecutionBarrier(executionBarrier);
    this.workerRuntime = options.workerRuntime ?? new ZLinkWorkerRuntime();
    this.context = createEntrySpotContext({
      serialExecutor: this.spotSerialExecutor,
      spotId: String(options.nativeSpot.routingId),
      objectGeneration: entrySpotGeneration(options.nativeSpot),
      nodeRid: options.nodeRid,
      handlers: this.handlers,
      outbound: this.outbound,
      timers: this.timers,
      serial: this.serial,
      getEntrySpot: () => this.entrySpot,
      spotNodeName: options.spotNodeName,
      providerResolver: options.providerResolver,
      runtimeEventPublisher: options.runtimeEventPublisher,
      workerRuntime: this.workerRuntime,
      destroyActor:
        options.entryActorRuntime === undefined
          ? undefined
          : (nodeRid, actor, signal) =>
              options.entryActorRuntime!.destroyActor(options.nativeNode, nodeRid, actor, signal)
    });
    this.entrySpot = undefined as unknown as ZLinkEntrySpot;
    applyEntrySpotHandlerRegistrations(this.handlers, options.entrySpotType, {
      actorSendHandlers: options.actorSendHandlers,
      actorRequestHandlers: options.actorRequestHandlers,
      packetHandlers: options.packetHandlers,
      subscriptionHandlers: options.subscriptionHandlers
    });
    const entrySpot = () => this.entrySpot as unknown as ZLinkSpot;
    // Dispatch compares activations by identity before it runs a handler.
    const packetActivation = {
      spotId: this.spotId,
      get spot() {
        return entrySpot();
      },
      serial: this.serial,
      handlers: this.handlers
    };
    this.packetDispatch = new ZLinkRoutedSpotPacketDispatch({
      resolveActivation: (spotId) => (spotId === this.spotId ? packetActivation : undefined),
      providerResolver: options.providerResolver,
      dispatchErrors: options.dispatchErrors
    });
    this.actorPacketDispatch = new ZLinkSpotActorPacketDispatch({
      admission: this.options.admission,
      spot: () => this.entrySpot as unknown as ZLinkSpot,
      spotId: () => String(this.options.nativeSpot.routingId),
      registry: this.actorHandlers,
      resolveActor: (targetActorId) => this.options.entryActorRuntime?.resolveActor(targetActorId),
      membership: this.options.entryActorRuntime?.actorIngressMembership,
      onDisconnectActor: (actor) => this.notifyDisconnectActor(actor),
      actorResponseSender: this.options.boundSessionRuntime?.sendActorResponse.bind(
        this.options.boundSessionRuntime
      ),
      actorErrorSender: this.options.boundSessionRuntime?.sendActorError.bind(
        this.options.boundSessionRuntime
      ),
      providerResolver: this.options.providerResolver,
      messageSerializers: this.options.messageSerializers,
      dispatchErrors: this.options.dispatchErrors
    });
  }

  /**
   * The Entry Spot serial dispatch line for Entry Spot-owned callbacks such as
   * lifecycle, timers, request continuations and worker completions. Actor
   * packets use the target actor mailbox instead.
   */
  get serialExecutor(): ZLinkSpotSerialTurnExecutor {
    return this.serial;
  }

  get nodeRid(): RoutingId {
    return this.options.nodeRid;
  }

  get spotId(): RoutingId {
    return this.options.nativeSpot.routingId;
  }

  dispatchSubscriptionRecord(
    topic: string,
    parts: readonly Message[],
    sourceRid: RoutingId | null,
    applicationMetadata?: ServiceMetadataWire | null
  ): Promise<void> {
    if (this.actorDispatch === undefined) {
      throw new ZLinkConfigurationException(
        `Entry Spot '${this.options.spotNodeName}' subscription runtime is not configured.`
      );
    }
    return this.actorDispatch.dispatchSubscriptionRecord(
      topic,
      parts,
      sourceRid,
      applicationMetadata
    );
  }

  dispatchPacket(
    packetName: string | undefined,
    payload: unknown,
    context: { readonly channelName: string; readonly contentType?: string },
    returnResponse: boolean
  ): Promise<unknown> {
    return returnResponse
      ? this.packetDispatch.request(this.spotId, packetName, payload, context)
      : this.packetDispatch.send(this.spotId, packetName, payload, context);
  }

  dispatchPacketEncoded<TPrepared = unknown>(
    packetName: string | undefined,
    decodePayload: (messageType?: Type) => unknown,
    context: { readonly channelName: string; readonly contentType?: string },
    returnResponse: boolean,
    prepareReply?: (response: unknown) => TPrepared,
    sendReply?: (reply: TPrepared) => void
  ): Promise<unknown> {
    return returnResponse
      ? this.packetDispatch.requestEncoded(
          this.spotId,
          packetName,
          decodePayload,
          context,
          prepareReply,
          sendReply
        )
      : this.packetDispatch.sendEncoded(this.spotId, packetName, decodePayload, context);
  }

  async create(): Promise<void> {
    const entrySpot = await createFreshProviderInstance(
      this.options.entrySpotType,
      this.options.providerResolver,
      this.context
    );
    this.entrySpot = entrySpot;
    Object.defineProperty(this.entrySpot, 'context', {
      configurable: true,
      enumerable: false,
      value: this.context
    });
    await addEntrySpotTimerRegistrations(
      this.timers,
      this.options.entrySpotType,
      this.entrySpot,
      this.serial,
      { timerHandlers: this.options.timerHandlers },
      {
        providerResolver: this.options.providerResolver,
        spotNodeName: this.options.spotNodeName,
        spotId: this.context.spotId,
        runtimeEventPublisher: this.options.runtimeEventPublisher
      }
    );
  }

  async configure(): Promise<void> {
    await this.entrySpot.configure?.();
  }

  async initialize(): Promise<void> {
    await this.spotSerialExecutor.executeLifecycle(() => this.entrySpot.onInitialize?.());
    this.attachActorJoinDispatch();
    this.initialized = true;
    this.options.metrics?.recordSpotCount(this.options.spotNodeName, 'entry', 1);
  }

  private closing?: Promise<void>;

  notifyClosing(deadline?: SpotClosingDeadline): Promise<void> {
    if (!this.initialized) return Promise.resolve();
    return (this.closing ??= (async () => {
      await this.spotSerialExecutor.waitForApplication();
      let completed = false;
      while (!completed) {
        while (this.serial.workers.hasRunning) {
          await this.serial.workers.drain();
        }
        completed = await this.spotSerialExecutor.executeLifecycle(async () => {
          if (this.serial.workers.hasRunning) return false;
          const close = (closingDeadline: SpotClosingDeadline) =>
            invokeSpotClosing(
              this.entrySpot.onClosing?.bind(this.entrySpot),
              ZLinkSpotCloseReason.HostShutdown,
              closingDeadline
            );
          await (deadline === undefined ? withLocalSpotClosingDeadline(close) : close(deadline));
          return true;
        });
      }
    })());
  }

  async dispose(deadline?: SpotClosingDeadline): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    const errors: unknown[] = [];
    const cleanup = async (operation: () => Promise<void> | void) => {
      try {
        await operation();
      } catch (error) {
        errors.push(error);
      }
    };
    await cleanup(() => this.notifyClosing(deadline));
    await cleanup(() => this.actorDispatch?.dispose());
    await cleanup(() => this.timers.dispose());
    await cleanup(() => this.spotSerialExecutor.close());
    await cleanup(() => disposeLifecycleHandlers(this.entrySpot, this.options.detachedTaskRunner));
    await cleanup(async () => {
      await this.options.entryActorRuntime?.releaseMembers?.(this.options.spotNodeName);
      await this.options.nativeSpot.dispose();
    });
    if (this.initialized) {
      this.options.metrics?.recordSpotCount(this.options.spotNodeName, 'entry', -1);
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Entry Spot cleanup failed.');
  }

  async notifyCreateActor(
    actor: ZLinkActor,
    createRequest: ZLinkMessage,
    signal?: AbortSignal
  ): Promise<ZLinkActorCreateResponse> {
    const callback = { started: false };
    try {
      throwIfAborted(signal);
      return await this.serial.execute(async () => {
        throwIfAborted(signal);
        callback.started = true;
        return (await this.entrySpot.onCreateActor?.(actor, createRequest)) ?? { accepted: true };
      });
    } catch (error) {
      if (callback.started) throw error;
      throw creationPreparationError(error);
    }
  }

  notifyJoinActor(
    actor: ZLinkActor,
    signal?: AbortSignal,
    onCallbackFailure?: (error: unknown) => void
  ): Promise<void> {
    throwIfAborted(signal);
    const joined = this.serial.executeLifecycleOperation(() =>
      this.serial.execute(async () => {
        try {
          await notifyEntryActorJoined(this.entrySpot, actor);
        } catch (error) {
          if (onCallbackFailure === undefined) throw error;
          onCallbackFailure(error);
        }
      })
    );
    // The Entry Spot and its Actor have separate gates. Put the same callback
    // ahead of the Actor's next dispatch and teardown without taking its gate
    // from the Join that is still running.
    void this.spotSerialExecutor
      .executeActor(actor.context.actorId, () => joined, {
        lane: 'lifecycle'
      })
      .catch(() => {
        // The caller observes joined. A closed mailbox has no next dispatch.
      });
    return joined;
  }

  /**
   * Completes the stateful MeshNode return-to-Entry-Spot path after Core has
   * accepted the membership reply. The native receive path performs the same
   * actor-manager transaction in its admission callback.
   */
  async commitServiceActorJoin(
    actor: ZLinkActor,
    handoffBacklog: readonly ZLinkActorHandoffPacket[] = [],
    signal?: AbortSignal,
    onCallbackFailure?: (error: unknown) => void
  ): Promise<void> {
    throwIfAborted(signal);
    const notifyJoined = () => this.notifyJoinActor(actor, signal, onCallbackFailure);
    if (this.options.entryActorRuntime === undefined) {
      await notifyJoined();
    } else {
      await this.options.entryActorRuntime.commitActorTransaction(actor, notifyJoined);
    }
    if (handoffBacklog.length > 0) {
      await this.replayActorBacklog(actor, handoffBacklog);
    }
  }

  executeActor<T>(
    actorId: string,
    operation: () => Promise<T>,
    onFailure?: (error: unknown) => T
  ): Promise<T> {
    return this.spotSerialExecutor.executeActorLifecycle(actorId, operation, onFailure);
  }

  discardActor(actorId: string, error: unknown): void {
    this.spotSerialExecutor.discardActor(actorId, error);
  }

  terminateActor(
    actorId: string,
    publishClosing: () => Promise<void>,
    terminal: () => Promise<void>
  ) {
    return this.spotSerialExecutor.terminateActor(actorId, publishClosing, terminal);
  }

  /**
   * Entry Spot membership does not have an application admission callback.
   * The shared core round-trip therefore accepts a valid returning Actor and
   * runs only the post-commit membership notification.
   */
  private attachActorJoinDispatch(): void {
    const dispatch = new ZLinkSpotActorJoinDispatch({
      admission: this.options.admission,
      nativeSpot: this.options.nativeSpot,
      createTopicMessage: this.options.createTopicMessage,
      serial: this.serial,
      actors: {
        resolveActor: (actorId) => this.options.entryActorRuntime?.resolveActor(actorId),
        getTarget: () => this.entrySpot,
        defaultAccept: true
      },
      packets: {
        handle: (delivery) => this.dispatchActorPacket(delivery),
        bindRemoteSession: (actor, sourceNodeRid, sourceSessionRid) => {
          if (routingIdsEqual(sourceNodeRid, this.options.nativeNode.routingId)) {
            return;
          }
          this.options.nativeNode.bindRemoteActorSession(actor, sourceNodeRid, sourceSessionRid);
        },
        replyNoBind: (info, parts, result) => this.replyActorNoBind(info, parts, result)
      },
      boundSessionRuntime: this.options.boundSessionRuntime,
      messageSerializers: this.options.messageSerializers,
      providerResolver: this.options.providerResolver,
      dispatchErrors: this.options.dispatchErrors,
      detachedTaskRunner: this.options.detachedTaskRunner
    });
    dispatch.configureHandlers(this.handlers.snapshot());
    dispatch.openSubscriptions();
    dispatch.attach();
    this.actorDispatch = dispatch;
  }

  notifyLeaveActor(
    actor: ZLinkActor,
    signal?: AbortSignal,
    _actorRef?: ActorRef,
    _membershipEpoch?: bigint
  ): Promise<void> {
    throwIfAborted(signal);
    return this.serial.executeDeparture(() => this.entrySpot.onLeaveActor(actor));
  }

  notifyDisconnectActor(actor: ZLinkActor, signal?: AbortSignal): Promise<void> {
    throwIfAborted(signal);
    return this.serial.execute(() => this.entrySpot.onDisconnectActor?.(actor));
  }

  async dispatchActorPacket(
    delivery: ZLinkActorPacketDelivery,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation,
    workOptions?: import('../execution/serial-execution-queue').ZLinkSerialWorkOptions
  ): Promise<unknown> {
    const closing = this.spotSerialExecutor.actorCloseAcceptance(delivery.actorId);
    if (closing !== undefined) {
      // Actor model §6.8: hold a disconnect notification until the `Closing` write ends.
      const notification = sessionDisconnectReply(delivery.parts);
      if (notification !== undefined) {
        if (await closing) return notification.response;
        return this.dispatchActorPacket(delivery, preparation, workOptions);
      }
    }
    return dispatchActorPacketInMailbox(
      (operation) =>
        this.spotSerialExecutor.executeActor(
          delivery.actorId,
          operation,
          workOptions,
          undefined,
          preparation
        ),
      () =>
        this.actorPacketDispatch.admitDelivery(
          undefined,
          delivery,
          this.options.actorHandoffRuntime
        )
    );
  }

  /** Restores source packets through the Entry Actor's existing executor. */
  admitActorPacketPrefix(
    actorId: string,
    records: readonly import('../actors/actor-handoff').ZLinkActorHandoffPrefixRecord[]
  ): import('../actors/actor-handoff').ZLinkActorHandoffPrefixAdmission {
    return this.spotSerialExecutor.admitActorPacketPrefix(
      actorId,
      records,
      (_serial, parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef) =>
        this.dispatchActorPacketInsideMailbox({
          origin: currentApplicationJobOrigin(),
          actorId,
          parts,
          returnResponse,
          remoteBoundSessionTarget,
          fallbackActorRef
        })
    );
  }

  private async replayActorBacklog(
    actor: ZLinkActor,
    backlog: readonly ZLinkActorHandoffPacket[]
  ): Promise<readonly ZLinkActorHandoffResult[]> {
    return await replayActorHandoffBacklog(
      backlog,
      (parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef) =>
        this.spotSerialExecutor.executeActor(actor.context.actorId, () =>
          this.dispatchActorPacketInsideMailbox({
            origin: 'remote',
            actorId: actor.context.actorId,
            parts,
            returnResponse,
            remoteBoundSessionTarget,
            fallbackActorRef
          })
        ),
      (index) =>
        this.options.runtimeEventPublisher?.publish({
          sourceName: 'zlink.framework.actor-handoff',
          timestamp: new Date(),
          marker: 'backlog_enqueued',
          actorId: actor.context.actorId,
          index
        })
    );
  }

  private async dispatchActorPacketInsideMailbox(
    delivery: ZLinkActorPacketDelivery
  ): Promise<unknown> {
    return this.actorPacketDispatch.dispatchDelivery(undefined, delivery);
  }

  private replyActorNoBind(
    info: ZLinkBackendActorRecvInfo,
    parts: readonly Message[],
    result: RequestResult
  ): void {
    this.options.nativeNode.replyActorNoBind(info, parts, result);
  }
}

function notifyEntryActorJoined(entrySpot: ZLinkEntrySpot, actor: ZLinkActor): Promise<void> {
  const callback = (
    entrySpot as unknown as {
      readonly onJoinedActor?: (joinedActor: ZLinkActor) => Promise<void>;
    }
  ).onJoinedActor;
  return callback === undefined ? Promise.resolve() : callback.call(entrySpot, actor);
}

function entrySpotGeneration(spot: ZLinkBackendSpot): bigint {
  return (
    spot.lifecycleGeneration ??
    (spot as Partial<ZLinkBackendSpot>).status?.().lifecycleGeneration ??
    0n
  );
}
