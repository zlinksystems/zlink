import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../contracts/Configuration/Registration';
import type { RunningApplication } from '../host/shutdown-observation';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import type { ZLinkDiagnosticLease } from '../diagnostics/diagnostic-log';
import {
  type ActorRef,
  type Type,
  type ZLinkActor,
  type ZLinkBoundSession,
  type ZLinkMessageSerializer,
  type ZLinkSession,
  type ZLinkSessionActor,
  type ZLinkSessionFactory,
  type ZLinkStreamCompressionCodec,
  type ZLinkStreamCompressionOptions,
  ZLinkMessage
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { DEFAULT_STREAM_NODE_MAX_MESSAGE_SIZE } from '../../contracts/Configuration/InternalDefaults';
import { zlinkDefaultLocationOptions } from '../../contracts/Locations/Options';
import type {
  ZLinkBackendActorSessionNode,
  ZLinkBackendAdapterFactory,
  ZLinkBackendContext,
  ZLinkBackendMeshNode,
  ZLinkBackendSocketMonitor,
  ZLinkBackendStreamSocket
} from '../backend/contracts';
import type { ZLinkMeshCompletionTable } from '../backend/mesh-completion-table';
import { ZLinkDispatchErrorReporter } from '../channels';
import {
  buildAdvertisedEndpoint,
  ZLinkConfigurationException,
  type ZLinkFrameworkRegistration
} from '../configuration';
import type { ZLinkListenerRecords } from '../foundation/listener-records';
import type { StreamSessionService } from '../foundation/service-runtime-contracts';
import { registerServiceSessionBindingIngressPort } from '../foundation/service-session-binding-ingress-port';
import {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} from '../host/application-job-queue';
import { ZLinkSubmitStatus, type ZLinkSubmitResult } from '../messaging/submission-result';
import {
  DEFAULT_TERMINAL_RELOCATION_CAPACITY,
  ZLinkActorSessionBindingRegistry,
  type ZLinkActorSessionAuthorityFence
} from './actor-session-binding-registry';
import {
  actorSessionBindingRuntimeOwner,
  registerActorSessionBindingRuntimeOwner
} from './actor-session-binding-runtime-owner';
import { ZLinkActorSessionLifecycleCoordinator } from './actor-session-lifecycle-coordinator';
import {
  ZLinkBoundActorRelaySender,
  type ZLinkBoundActorRelaySenderOptions
} from './bound-actor-relay-sender';
import {
  DefaultZLinkBoundSessionResponseTarget,
  type ZLinkBoundSessionResponseTarget
} from './bound-session-response-target';
import { ZLinkBoundSessionService, type ZLinkBoundSessionTransport } from './bound-session-service';
import { normalizeStreamAuthenticationAdmission } from '../../contracts/Configuration/RegistrationNormalizers';
import { ZLinkAuthenticationAdmission } from './authentication-admission';
import { ConnectTokenRecord, ConnectTokenVerification } from './connect-token-verification';
import type { AdmissionTickets } from './admission-tickets';
import { AdmissionQueueNode } from './admission-queue-node';
import {
  AdmissionEnqueue,
  AdmissionNodeReport,
  AdmissionAdmitPermit,
  AdmissionReleasePermit,
  admissionUpdate,
  type AdmissionNodeIdentity,
  type AdmissionOwner
} from './admission-queue-messages';
import { admissionQueueSpotType } from '../../contracts/Configuration/RegistrationNormalizers';
import type { ZLinkSpotAddressTransport } from '../spots/spot-outbound';
import { requireOneWayCompletion } from '../messaging/submission-result';
import { ZLinkManagedStream } from './managed-stream';
import {
  messageToBytes,
  decodeStreamFrame,
  decodeStreamHeader,
  encodeStreamFrame,
  ZLinkStreamCodec,
  ZLinkStreamMessageKind,
  type ZLinkStreamFrameHeader,
  type ZLinkStreamReplyMessageKind
} from './protocol';
import { ZLinkSessionActorCoordinator } from './session-actor-coordinator';
import {
  DefaultZLinkBoundSession,
  DefaultZLinkSessionActor,
  DefaultZLinkSessionContext
} from './session-context';
import { createStreamSessionInstance } from './session-provider';
import type {
  ZLinkActorRouteCommitOptions,
  ZLinkSessionBindingConfirmationOptions,
  ZLinkSessionBindingIdentity
} from './stream-binding-runtime-ports';
import {
  decompressStreamPayload,
  resolveStreamCompressionCodec,
  ZLinkStreamFrameMessageFactory
} from './stream-frame-factory';
import { simpleMessage } from './stream-message-utils';
import {
  ZLinkStreamSessionNodeRuntime as ZLinkStreamSessionNodeRuntimeCore,
  ZLinkStreamSessionRuntime as ZLinkStreamSessionRuntimeCore,
  type ZLinkStreamSessionNodeRuntimeOptions as ZLinkStreamSessionNodeRuntimeCoreOptions,
  type ZLinkStreamSessionRuntimeOptions as ZLinkStreamSessionRuntimeCoreOptions
} from './stream-session-runtime';
const DEFAULT_STREAM_SERVICE_SHUTDOWN_TIMEOUT_MS = 1000;
const reportPeriodMs = 1_000;
export { ZLinkActorSessionLifecycleCoordinator } from './actor-session-lifecycle-coordinator';
export { ZLinkActorSessionBindingRegistry } from './actor-session-binding-registry';
export { zlinkStreamLz4CompressionCodec } from './stream-frame-factory';
export { ZLinkManagedStream } from './managed-stream';
export {
  DefaultZLinkBoundSession,
  DefaultZLinkBoundSessionFactory,
  DefaultZLinkSessionActor,
  DefaultZLinkSessionContext
} from './session-context';
export type {
  ZLinkBoundSessionResponseTarget,
  ZLinkBoundSessionSubmission,
  ZLinkBoundSessionSubmissionTurn
} from './bound-session-response-target';
export { createBoundSessionSubmission } from './bound-session-response-target';
export type {
  ZLinkBoundSessionDisconnectOptions,
  ZLinkBoundSessionSendOptions,
  ZLinkBoundSessionTransport
} from './bound-session-service';

export interface ZLinkStreamBindingRuntimeOptions {
  readonly diagnosticLease?: ZLinkDiagnosticLease;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly transport?: ZLinkBoundSessionTransport;
  readonly messageFactory?: ZLinkStreamMessageFactory;
  readonly streamPayloadCodec?: ZLinkStreamPayloadCodec;
  readonly streamCompression?: ZLinkStreamCompressionOptions;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly actorBindTimeoutMs?: number;
  readonly disconnectTimeoutMs?: number;
  readonly sessionRelocationSealTimeoutMs?: number;
  readonly nativeActorMeshNameProvider?: () => string | undefined;
  readonly actorRefResolver?: (actor: ZLinkActor) => ActorRef;
  readonly actorAuthorityFenceResolver?: (
    actorId: string,
    signal?: AbortSignal,
    bindTarget?: ActorRef
  ) => Promise<ZLinkActorSessionAuthorityFence | undefined>;
  readonly nativeActorNodeProvider?: () =>
    | {
        status(): { readonly routingId: unknown };
      }
    | undefined;
  readonly confirmRemoteActorSessionBinding?: (
    actor: ActorRef,
    signal?: AbortSignal,
    options?: ZLinkSessionBindingConfirmationOptions
  ) => Promise<void>;
  readonly errorSink?: () =>
    | {
        reportRuntimeTaskException(taskName: string, error: unknown): void;
      }
    | undefined;
  readonly relay?: ZLinkBoundActorRelaySenderOptions['relay'];
  readonly shutdownSignal?: ZLinkBoundActorRelaySenderOptions['shutdownSignal'];
  readonly notifyDisconnected?: ZLinkBoundActorRelaySenderOptions['notifyDisconnected'];
  readonly flowCreationEnabled?: () => boolean;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
}

export interface ZLinkStreamPayloadCodec {
  encode(payload: unknown): {
    readonly codec: ZLinkStreamCodec;
    readonly payload: Uint8Array;
  };
}

export interface ZLinkStreamMessageFactory {
  createTextMessage(payload: string): Message;
  createBinaryMessage?(payload: Uint8Array): Message;
}

export interface ZLinkStreamSessionRuntimeOptions extends Omit<
  ZLinkStreamSessionRuntimeCoreOptions,
  'bindingRuntime'
> {
  readonly bindingRuntime?: ZLinkStreamBindingRuntime;
}

export interface ZLinkStreamSessionNodeRuntimeOptions extends Omit<
  ZLinkStreamSessionNodeRuntimeCoreOptions,
  'bindingRuntime'
> {
  readonly bindingRuntime?: ZLinkStreamBindingRuntime;
}

export interface ZLinkStreamRuntimeManagerOptions {
  readonly diagnosticLease?: ZLinkTelemetryLease;
  readonly listenerRecords?: ZLinkListenerRecords;
  readonly registration: ZLinkFrameworkRegistration;
  readonly backendAdapterFactory: ZLinkBackendAdapterFactory;
  readonly context: ZLinkBackendContext;
  readonly bindingRuntime: ZLinkStreamBindingRuntime;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly acceptNewSession?: (meshName?: string) => boolean;
  readonly primaryMeshName?: string;
  readonly nativeMeshNode?: ZLinkBackendMeshNode;
  readonly meshCompletions?: ZLinkMeshCompletionTable;
  readonly nativeMeshNodeForName?: (meshName: string) => ZLinkBackendMeshNode | undefined;
  readonly meshCompletionsForName?: (meshName: string) => ZLinkMeshCompletionTable | undefined;
  readonly applicationJobQueue?: ApplicationJobQueue;
  readonly admissionQueueRuntime?: {
    readonly transport: ZLinkSpotAddressTransport;
    readonly tickets: AdmissionTickets;
    readonly local: (meshName: string) => AdmissionNodeIdentity | undefined;
    readonly owner: () => AdmissionOwner | undefined;
    readonly error: (error: unknown) => void;
  };
}

// A STREAM node's native resources, recorded as each one is created. The
// manager owns them from creation, so `dispose` releases whatever a failed
// `start` had already opened; an unreleased socket keeps the context from
// terminating.
interface ZLinkStartedStreamNode {
  readonly meshName?: string;
  readonly socket: ZLinkBackendStreamSocket;
  readonly nativeSessionServices: StreamSessionService[];
  monitor?: ZLinkBackendSocketMonitor;
  runtime?: ZLinkStreamSessionNodeRuntimeCore;
}

export class ZLinkStreamRuntimeManager {
  private authenticationAdmission: ZLinkAuthenticationAdmission | undefined;
  private admissionReportTimer?: ReturnType<typeof setInterval>;
  private readonly admissionQueueStop = new AbortController();
  private readonly nodes = new Map<string, ZLinkStartedStreamNode>();
  private readonly applicationJobQueue: ApplicationJobQueue;

  constructor(private readonly options: ZLinkStreamRuntimeManagerOptions) {
    this.applicationJobQueue =
      options.applicationJobQueue ??
      new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  }

  start(): void {
    const streamNodes = this.options.registration.streamNodes;
    const first = streamNodes.values().next().value;
    if (first === undefined) return;
    if (first.authenticationPacketName !== undefined) {
      this.authenticationAdmission = new ZLinkAuthenticationAdmission(
        normalizeStreamAuthenticationAdmission(first),
        this.options.metrics,
        this.options.dispatchErrors
      );
    }
    const route = this.options.registration.admissionQueueRoute;
    const runtime = this.options.admissionQueueRuntime;
    if (route !== undefined && runtime === undefined) {
      throw new ZLinkConfigurationException('STREAM admission queue runtime is required.');
    }
    const call =
      route === undefined
        ? undefined
        : {
            instanceSpot: true,
            instanceSpotType: admissionQueueSpotType,
            initialMeshName: route.meshName
          };
    const queue =
      route === undefined || runtime === undefined
        ? undefined
        : new AdmissionQueueNode(runtime.tickets, first.admissionGlobalLimit !== undefined, {
            signal: this.admissionQueueStop.signal,
            requestTimeoutMs: this.options.registration.requestTimeoutMs,
            local: () => runtime.local(route.meshName),
            owner: runtime.owner,
            limit: () => first.maxConcurrentAuthentications!,
            inFlight: () => this.authenticationAdmission!.activeCount,
            report: (report) =>
              runtime.transport.requestToSpotAddress(
                route.spotId,
                new AdmissionNodeReport(report),
                { ...call!, signal: this.admissionQueueStop.signal }
              ),
            acquire: (request) =>
              runtime.transport.requestToSpotAddress(
                route.spotId,
                new AdmissionAdmitPermit(request),
                call!
              ),
            release: (release) => {
              void runtime.transport
                .sendToSpotAddress(route.spotId, new AdmissionReleasePermit(release), call!)
                .then((result) => requireOneWayCompletion(result, 'Admission permit release'))
                .catch(runtime.error);
            },
            error: runtime.error
          });
    const streamAdapter = this.options.backendAdapterFactory.createStreamAdapter();
    const monitoringAdapter = this.options.backendAdapterFactory.createMonitoringAdapter();
    // One connect token consumption record per server instance (02-udp-transport.md:87,115):
    // nodes with the same Spot address, key and protocol share it.
    const connectTokenRecords = new Map<string, ConnectTokenRecord>();
    for (const [nodeName, streamNode] of streamNodes) {
      const tokenOptions = streamNode.connectTokenVerification;
      let connectTokenVerification: ConnectTokenVerification | undefined;
      if (tokenOptions?.enabled === true) {
        const recordKey = [
          tokenOptions.spotAddress!,
          Buffer.from(tokenOptions.key!).toString('hex'),
          tokenOptions.protocolId!.toString()
        ].join('/');
        let record = connectTokenRecords.get(recordKey);
        if (record === undefined) {
          record = new ConnectTokenRecord(Date.now());
          connectTokenRecords.set(recordKey, record);
        }
        connectTokenVerification = new ConnectTokenVerification(
          tokenOptions,
          record,
          nodeName,
          this.options.metrics
        );
      }
      const actorDispatchEnabled = streamNode.actorDispatchEnabled === true;
      const applicationMeshName = actorDispatchEnabled ? this.options.primaryMeshName : undefined;
      const nativeMeshNode = actorDispatchEnabled ? this.options.nativeMeshNode : undefined;
      const meshCompletions = actorDispatchEnabled ? this.options.meshCompletions : undefined;
      const socket = streamAdapter.createStreamSocket(this.options.context);
      socket.lingerMs = STREAM_LINGER_MS;
      const node: ZLinkStartedStreamNode = {
        meshName: applicationMeshName,
        socket,
        nativeSessionServices: []
      };
      this.nodes.set(nodeName, node);
      // Core uses -1 as the explicit unlimited value. The Framework value 0
      // means that it adds no separate STREAM cap, so preserve that meaning
      // when applying the socket option.
      const maxMessageSize = streamNode.maxMessageSize ?? DEFAULT_STREAM_NODE_MAX_MESSAGE_SIZE;
      socket.maxMessageSize = maxMessageSize === 0 ? -1 : maxMessageSize;
      const tlsServer = streamNode.tlsServer;
      if (tlsServer !== undefined) {
        socket.setTlsServer(
          tlsServer.certificatePath,
          tlsServer.keyPath,
          tlsServer.requireClientCertificate ?? false
        );
      }
      const { fallbackEndpoint } = streamNode;
      const transport = fallbackEndpoint === undefined ? 'tcp' : 'udp';
      if (transport === 'udp') {
        socket.configureUdp!(
          tokenOptions!.key!,
          tokenOptions!.previousKey,
          tokenOptions!.protocolId!,
          tokenOptions!.spotAddress!
        );
      }
      // Core does not replay monitor events, so the monitor is open before the first address:
      // a connection made the moment the address opens still reports ConnectionReady.
      const monitor = monitoringAdapter.openSocketMonitor(socket, 128n * 1024n * 1024n);
      node.monitor = monitor;
      socket.bind(streamNode.bind!);
      const boundEndpoint = socket.lastEndpoint ?? streamNode.bind!;
      const advertisedEndpoint = buildAdvertisedEndpoint(
        boundEndpoint,
        streamNode.advertiseHost,
        transport
      );
      if (transport === 'udp') socket.bind(fallbackEndpoint!);
      if (advertisedEndpoint === undefined) {
        throw new ZLinkConfigurationException(
          `STREAM node '${nodeName}' advertised host is incompatible with the bind endpoint, received '${boundEndpoint}'.`
        );
      }
      const nativeSessionRoutes = new Map<
        string,
        {
          readonly service: StreamSessionService;
          readonly completions: ZLinkMeshCompletionTable;
        }
      >();
      if (actorDispatchEnabled) {
        for (const [meshName, mesh] of this.options.registration.spotNodes) {
          const isPrimaryMesh = meshName === applicationMeshName;
          if (!isPrimaryMesh && mesh.objectRole !== 'client' && mesh.objectRole !== 'server')
            continue;
          const meshNode =
            this.options.nativeMeshNodeForName?.(meshName) ??
            (isPrimaryMesh ? nativeMeshNode : undefined);
          const completions =
            this.options.meshCompletionsForName?.(meshName) ??
            (isPrimaryMesh ? meshCompletions : undefined);
          const createService = meshNode?.createStreamSessionService;
          if (typeof createService !== 'function' || completions === undefined) continue;
          const service = createService.call(meshNode, socket.nativeInstance as never);
          node.nativeSessionServices.push(service);
          const bindingOwner = actorSessionBindingRuntimeOwner(this.options.bindingRuntime);
          registerServiceSessionBindingIngressPort(service, {
            actorSlot: (actorId, sessionRid) => bindingOwner.actorSlot(actorId, sessionRid),
            submitUnreliable: bindingOwner.submitUnreliable
          });
          nativeSessionRoutes.set(meshName, {
            service,
            completions
          });
        }
      }
      const nativeSessionService =
        applicationMeshName === undefined
          ? undefined
          : nativeSessionRoutes.get(applicationMeshName)?.service;
      const sessionType = streamNode.session!;
      const sessionHandlerTypes =
        (streamNode as unknown as Record<symbol, readonly Type[] | undefined>)[
          Symbol.for('@zlink-systems/framework:session-handler-types')
        ] ?? [];
      // The runtime disposes the poller, so the poller is created where nothing
      // can fail before the runtime owns it.
      const readablePoller = streamAdapter.createReadablePoller(socket);
      const sessionRuntime = new ZLinkStreamSessionNodeRuntimeCore({
        diagnosticLease: this.options.diagnosticLease,
        nodeName,
        sessionTypeName: sessionType.name,
        heartbeatIntervalMs: streamNode.heartbeatIntervalMs,
        heartbeatTimeoutMs: streamNode.heartbeatTimeoutMs,
        idleTimeoutMs: streamNode.idleTimeoutMs,
        socket,
        createPacket: () => streamAdapter.createStreamPacket(),
        readablePoller,
        applicationJobQueue: this.applicationJobQueue,
        authenticationAdmission: this.authenticationAdmission,
        tokenVerification: connectTokenVerification,
        admissionQueue: queue,
        enqueueAdmission:
          queue === undefined
            ? undefined
            : async (connection) => {
                const { delivery } = await queue.enqueue(
                  (timeoutMs, signal) =>
                    runtime!.transport.requestToSpotAddress(
                      route!.spotId,
                      new AdmissionEnqueue({ connection }),
                      { ...call!, timeoutMs, signal }
                    ),
                  { connection }
                );
                return admissionUpdate(delivery);
              },
        onError: queue === undefined ? undefined : runtime!.error,
        nativeSessionService,
        meshCompletions,
        nativeSessionRouteForMesh: (meshName) => nativeSessionRoutes.get(meshName),
        monitor,
        bindingRuntime: this.options.bindingRuntime,
        acceptNewSession: () => this.options.acceptNewSession?.(applicationMeshName) !== false,
        dispatchErrors: this.options.dispatchErrors,
        metrics: this.options.metrics,
        providerResolver: this.options.providerResolver,
        messageSerializers: this.options.registration.messageSerializers,
        replacementCallbackTimeoutMs: this.options.registration.sessionReplacementCallbackTimeoutMs,
        sessionFactory: (context) =>
          createStreamSessionInstance(
            sessionType as Type<ZLinkSession> | Type<ZLinkSessionFactory>,
            this.options.providerResolver,
            context,
            sessionHandlerTypes
          )
      });
      node.runtime = sessionRuntime;
      sessionRuntime.start();
      this.options.listenerRecords?.record('stream', nodeName, advertisedEndpoint);
    }
    if (queue !== undefined) {
      this.admissionReportTimer = setInterval(() => {
        void queue
          .report()
          .then(async (reply) => {
            if (reply === undefined) return;
            for (const delivery of reply.deliveries) {
              await this.nodes
                .get(delivery.streamName)
                ?.runtime?.deliverAdmission(delivery)
                .catch(runtime!.error);
            }
          })
          .catch((error) => {
            if (!this.admissionQueueStop.signal.aborted) runtime!.error(error);
          });
      }, reportPeriodMs);
      this.admissionReportTimer.unref();
    }
  }

  async dispose(
    shutdownSignal?: AbortSignal,
    listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    clearInterval(this.admissionReportTimer);
    for (const node of this.nodes.values()) {
      limitStreamLinger(node.socket, listenerLingerDeadline);
    }
    this.admissionQueueStop.abort();
    const nodes = [...this.nodes.values()];
    try {
      for (const node of nodes.reverse()) {
        await node.runtime?.dispose(shutdownSignal);
        for (const service of node.nativeSessionServices) {
          service.shutdown(DEFAULT_STREAM_SERVICE_SHUTDOWN_TIMEOUT_MS);
          service.close();
        }
        await node.monitor?.dispose();
        limitStreamLinger(node.socket, listenerLingerDeadline);
        await node.socket.dispose();
      }
      this.nodes.clear();
    } finally {
      this.authenticationAdmission?.dispose();
    }
  }

  resetAuthenticationAdmissionMetrics(): void {
    this.authenticationAdmission?.resetMetrics();
  }

  /** Attaches an already-built node without native listeners, for runtime tests. */
  attachNodeForTesting(nodeName: string, node: ZLinkStartedStreamNode): void {
    this.nodes.set(nodeName, node);
  }

  collectRunning(items: RunningApplication[]): void {
    for (const node of this.nodes.values()) node.runtime?.collectRunning(items);
  }

  shutdownSnapshot() {
    return [...this.nodes.entries()].map(([nodeName, node]) => ({
      nodeName,
      meshName: node.meshName,
      sessions: node.runtime?.shutdownSnapshot() ?? []
    }));
  }

  clearMeshLinger(meshName: string): void {
    for (const node of this.nodes.values()) {
      if (node.meshName === meshName) node.socket.lingerMs = 0;
    }
  }

  async notifyServerDrain(
    meshName: string,
    listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    const nodes = [...this.nodes.values()].filter((node) => node.meshName === meshName);
    for (const node of nodes) {
      limitStreamLinger(node.socket, listenerLingerDeadline);
    }
    await Promise.all(
      nodes.map((node) => node.runtime?.drainCloseSessions(listenerLingerDeadline?.signal))
    );
  }

  async notifyUnscopedServerDrain(
    shutdownSignal: AbortSignal,
    listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    const nodes = [...this.nodes.values()].filter((node) => node.meshName === undefined);
    for (const node of nodes) {
      limitStreamLinger(node.socket, listenerLingerDeadline);
    }
    await Promise.all(nodes.map((node) => node.runtime?.drainCloseSessions(shutdownSignal)));
  }
}

export class ZLinkStreamSessionRuntime extends ZLinkStreamSessionRuntimeCore {
  constructor(
    options: ZLinkStreamSessionRuntimeOptions,
    routingId: unknown,
    removeSession?: (sessionId: string, session: ZLinkStreamSessionRuntime) => void
  ) {
    // Spec 27 §4: a default-constructed binding runtime must still honor the
    // process diagnostics level, so wire its Off gate to the runtime's
    // dispatch-error flow tracer.
    const bindingRuntime =
      options.bindingRuntime ??
      new ZLinkStreamBindingRuntime({
        dispatchErrors: options.dispatchErrors,
        flowCreationEnabled: () => options.dispatchErrors?.flow.flowCreationEnabled() ?? true
      });
    super(
      {
        ...options,
        bindingRuntime
      },
      routingId,
      removeSession === undefined
        ? undefined
        : (sessionId, session) =>
            removeSession(sessionId, session as unknown as ZLinkStreamSessionRuntime)
    );
  }
}

export class ZLinkStreamSessionNodeRuntime extends ZLinkStreamSessionNodeRuntimeCore {
  constructor(options: ZLinkStreamSessionNodeRuntimeOptions) {
    // Spec 27 §4: keep the default binding runtime's flow creation behind the
    // process diagnostics Off gate (see ZLinkStreamSessionRuntime above).
    const bindingRuntime =
      options.bindingRuntime ??
      new ZLinkStreamBindingRuntime({
        dispatchErrors: options.dispatchErrors,
        flowCreationEnabled: () => options.dispatchErrors?.flow.flowCreationEnabled() ?? true
      });
    super({
      ...options,
      bindingRuntime
    });
  }
}

export class ZLinkStreamBindingRuntime {
  readonly routes: ZLinkActorSessionBindingRegistry<
    DefaultZLinkSessionContext,
    DefaultZLinkSessionActor
  >;
  private readonly frameMessages: ZLinkStreamFrameMessageFactory;
  private readonly compressionCodec: ZLinkStreamCompressionCodec | undefined;
  private readonly boundSessions: ZLinkBoundSessionService;
  private readonly sessionActors: ZLinkSessionActorCoordinator;
  private readonly boundActorRelay: ZLinkBoundActorRelaySender;

  constructor(options: ZLinkStreamBindingRuntimeOptions = {}) {
    const runtimeOptions = {
      ...options,
      actorBindTimeoutMs: options.actorBindTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS
    };
    this.routes = new ZLinkActorSessionBindingRegistry<
      DefaultZLinkSessionContext,
      DefaultZLinkSessionActor
    >(
      DEFAULT_TERMINAL_RELOCATION_CAPACITY,
      runtimeOptions.sessionRelocationSealTimeoutMs ??
        zlinkDefaultLocationOptions.sessionRelocationSealTimeoutMs,
      runtimeOptions.errorSink,
      runtimeOptions.diagnosticLease
    );
    this.compressionCodec = resolveStreamCompressionCodec(runtimeOptions.streamCompression);
    this.frameMessages = new ZLinkStreamFrameMessageFactory(runtimeOptions);
    this.boundSessions = new ZLinkBoundSessionService(
      this.routes,
      this.frameMessages,
      runtimeOptions
    );
    const actorSessionLifecycle = new ZLinkActorSessionLifecycleCoordinator();
    this.sessionActors = new ZLinkSessionActorCoordinator(
      this.routes,
      this,
      runtimeOptions,
      actorSessionLifecycle
    );
    this.boundActorRelay = new ZLinkBoundActorRelaySender(
      this.routes,
      this.frameMessages,
      runtimeOptions,
      actorSessionLifecycle
    );
    registerActorSessionBindingRuntimeOwner(this, {
      prepareSessionRelocationSeal: (...args) => this.routes.prepareSessionRelocationSeal(...args),
      acceptSessionRelocationRoute: (value, apply) =>
        this.routes.acceptSessionRelocationRoute(value, apply),
      clearSessionRelocationResults: () => this.routes.clearSessionRelocationResults(),
      actorSlot: async (actorId, sessionRid) =>
        (await this.routes.routeForSessionBinding(actorId, sessionRid))?.actorSlot,
      submitUnreliable: async (actorId, sessionRid, frame, channel) => {
        const route = await this.routes.routeForSessionBinding(actorId, sessionRid);
        if (route === undefined) return false;
        return (
          (
            await this.routes.submitCurrent(actorId, route.bindingToken, (current) =>
              current.context.stream.submitUnreliableFrame(frame, channel, current)
            )
          )?.status === ZLinkSubmitStatus.Submitted
        );
      },
      relocationSnapshot: (actorId, sealId) => this.routes.relocationSnapshot(actorId, sealId),
      applyRelocation: (...args) => this.routes.applyRelocation(...args),
      observeRelocationTerminal: (...args) => this.routes.observeRelocationTerminal(...args),
      clearRelocation: (...args) => this.routes.clearRelocation(...args),
      committedRoute: async (actorId) => {
        const route = await this.routes.route(actorId);
        return route === undefined
          ? undefined
          : { actor: route.actor.ref, authorityFence: route.authorityFence };
      }
    });
  }

  createSessionContext(
    stream: ZLinkManagedStream,
    close?: (signal?: AbortSignal) => Promise<void>,
    providerResolver?: ZLinkProviderResolver,
    connectTokenVerification?: ConnectTokenVerification
  ): DefaultZLinkSessionContext {
    return new DefaultZLinkSessionContext(
      this,
      stream,
      close,
      providerResolver,
      stream.diagnosticLease,
      connectTokenVerification
    );
  }

  createBoundSession(actorId: string): ZLinkBoundSession {
    return new DefaultZLinkBoundSession(this, actorId);
  }

  async bind(
    context: DefaultZLinkSessionContext,
    actorOrRef: ZLinkActor | ActorRef,
    signal?: AbortSignal
  ): Promise<DefaultZLinkSessionActor> {
    return await this.sessionActors.bind(context, actorOrRef, signal);
  }

  async bindOrGet(
    context: DefaultZLinkSessionContext,
    actorRef: ActorRef,
    signal?: AbortSignal
  ): Promise<DefaultZLinkSessionActor> {
    return await this.sessionActors.bindOrGet(context, actorRef, signal);
  }

  async find(actorId: string): Promise<DefaultZLinkSessionActor | undefined> {
    return await this.routes.find(actorId);
  }

  async hasBoundSession(actorId: string): Promise<boolean> {
    return (await this.routes.find(actorId)) !== undefined;
  }

  async captureBoundSessionResponseTarget(
    actor: ZLinkSessionActor
  ): Promise<ZLinkBoundSessionResponseTarget | undefined> {
    const bindingToken = (actor as { readonly bindingToken?: unknown }).bindingToken;
    if (typeof bindingToken !== 'string') {
      return undefined;
    }
    const claim = await this.routes.capturePendingReplyClaim(actor.actorId, actor, bindingToken);
    if (claim === undefined) return undefined;
    return new DefaultZLinkBoundSessionResponseTarget(
      this.frameMessages,
      claim.context,
      actor.actorId
    );
  }

  async rebindActor(actorRef: ActorRef, signal?: AbortSignal): Promise<void> {
    await this.sessionActors.rebindActor(actorRef, signal);
  }

  async refreshActor(actorRef: ActorRef, signal?: AbortSignal): Promise<void> {
    await this.sessionActors.refreshActor(actorRef, signal);
  }

  async commitActorRoute(
    actorRef: ActorRef,
    signal?: AbortSignal,
    options?: ZLinkActorRouteCommitOptions
  ): Promise<void> {
    await this.sessionActors.commitActorRoute(actorRef, signal, options);
  }

  async retireRemoteBinding(
    actorRef: ActorRef,
    sessionRid: ActorRef['nodeRid'],
    bindingGeneration: bigint,
    signal?: AbortSignal
  ): Promise<boolean> {
    return await this.sessionActors.retireRemoteBinding(
      actorRef,
      sessionRid,
      bindingGeneration,
      signal
    );
  }

  async authorityFence(actorId: string): Promise<
    | {
        readonly authorityOwnerGeneration: bigint;
        readonly ownerLeaseGeneration: bigint;
      }
    | undefined
  > {
    return await this.sessionActors.authorityFence(actorId);
  }

  async sessionRouteFence(actorId: string) {
    return await this.sessionActors.sessionRouteFence(actorId);
  }

  async abortActorRouteSeal(actorId: string, sealId: string): Promise<boolean> {
    return await this.routes.abortSeal(actorId, sealId);
  }

  async validateActorRouteSeal(actorId: string, sealId: string): Promise<boolean> {
    return await this.routes.validateSeal(actorId, sealId);
  }

  async unbind(
    actorId: string,
    context: DefaultZLinkSessionContext,
    bindingToken: string
  ): Promise<void> {
    await this.routes.unbind(actorId, context, bindingToken);
  }

  async unbindActor(actorId: string): Promise<void> {
    await this.routes.unbindActor(actorId);
  }

  async cleanup(context: DefaultZLinkSessionContext): Promise<void> {
    await this.boundActorRelay.notifyPhysicalDisconnect(context);
  }

  async sendBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    return await this.boundSessions.sendBoundSession(
      actorId,
      message,
      packetName,
      metadata,
      signal,
      unreliableChannel
    );
  }

  async submitLocalBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    return await this.boundSessions.submitLocalBoundSession(
      actorId,
      message,
      packetName,
      metadata,
      signal,
      unreliableChannel
    );
  }

  async sendLocalBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>
  ): Promise<boolean> {
    return await this.boundSessions.sendLocalBoundSession(actorId, message, packetName, metadata);
  }

  async sendLocalBoundSessionResponse(
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean
  ): Promise<boolean> {
    return await this.boundSessions.sendLocalBoundSessionResponse(
      actorId,
      packetName,
      requestSeq,
      message,
      metadata,
      compressPayload
    );
  }

  async sendLocalBoundSessionFrame(actorId: string, frame: Buffer): Promise<boolean> {
    return await this.boundSessions.sendLocalBoundSessionFrame(actorId, frame);
  }

  async sendLocalBoundSessionError(
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>
  ): Promise<boolean> {
    return await this.boundSessions.sendLocalBoundSessionError(
      actorId,
      packetName,
      requestSeq,
      error,
      metadata
    );
  }

  async sendNativeBoundSession(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult> {
    return await this.boundSessions.sendNativeBoundSession(
      node,
      actorRef,
      message,
      packetName,
      metadata,
      signal
    );
  }

  async sendNativeBoundSessionResponse(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    packetName: string,
    requestSeq: bigint,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean,
    signal?: AbortSignal
  ): Promise<void> {
    await this.boundSessions.sendNativeBoundSessionResponse(
      node,
      actorRef,
      packetName,
      requestSeq,
      message,
      metadata,
      compressPayload,
      signal
    );
  }

  async sendNativeBoundSessionError(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal
  ): Promise<void> {
    await this.boundSessions.sendNativeBoundSessionError(
      node,
      actorRef,
      packetName,
      requestSeq,
      error,
      metadata,
      signal
    );
  }

  async disconnectNativeBoundSession(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void> {
    await this.boundSessions.disconnectNativeBoundSession(node, actorRef, timeoutMs, signal);
  }

  async disconnectBoundSession(actorId: string, signal?: AbortSignal): Promise<void> {
    await this.boundSessions.disconnectBoundSession(actorId, signal);
  }

  async closeSessionBinding(
    actorId: string,
    expected: ZLinkSessionBindingIdentity,
    signal?: AbortSignal
  ): Promise<void> {
    await this.boundSessions.closeSessionBinding(actorId, expected, signal);
  }

  async relay(
    actor: DefaultZLinkSessionActor,
    payload: ZLinkMessage,
    dispatchHeader?: ZLinkStreamFrameHeader
  ): Promise<ZLinkSubmitResult> {
    return await this.boundActorRelay.relay(actor, payload, dispatchHeader);
  }

  async notifyDisconnected(actor: DefaultZLinkSessionActor, signal?: AbortSignal): Promise<void> {
    await this.boundActorRelay.notifyDisconnected(actor, signal);
  }

  createTextMessage(payload: string): Message {
    return this.frameMessages.createTextMessage(payload);
  }

  createBinaryMessage(payload: Uint8Array): Message {
    return this.frameMessages.createBinaryMessage(payload);
  }

  decompressPayload(payload: Message, maxMessageSize: number): Message {
    return simpleMessage(
      decompressStreamPayload(messageToBytes(payload), this.compressionCodec, maxMessageSize)
    ) as Message;
  }

  createJsonSendFrame(
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    payload: unknown,
    streamSessionId?: string,
    actorId?: string
  ) {
    return this.frameMessages.createJsonSendFrame(
      packetName,
      metadata,
      payload,
      streamSessionId,
      actorId
    );
  }

  createJsonFrameMessage(
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    correlationId?: string,
    actorSlot?: number,
    streamSessionId?: string,
    actorId?: string
  ): Message {
    return this.frameMessages.createJsonFrameMessage(
      kind,
      packetName,
      metadata,
      compressed,
      requestSeq,
      payload,
      correlationId,
      actorSlot,
      streamSessionId,
      actorId
    );
  }

  async submitReply(
    context: DefaultZLinkSessionContext,
    requestHeader: ZLinkStreamFrameHeader,
    kind: ZLinkStreamReplyMessageKind,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    payload: unknown,
    onEncoded?: () => void
  ): Promise<ZLinkSubmitResult> {
    const frame = this.frameMessages.createJsonReplyFrameMessage(
      requestHeader,
      kind,
      metadata,
      compressed,
      payload
    );
    try {
      onEncoded?.();
      return await this.routes.submitReply(context, requestHeader, async (header) => {
        if (header === requestHeader) return await context.stream.submitRaw(frame);
        const encoded = decodeStreamFrame(messageToBytes(frame));
        const normalized = this.createBinaryMessage(
          encodeStreamFrame(
            {
              ...decodeStreamHeader(encoded.header),
              actorSlot: header.actorSlot
            },
            encoded.payload
          )
        );
        try {
          return await context.stream.submitRaw(normalized);
        } finally {
          normalized.close();
        }
      });
    } finally {
      frame.close();
    }
  }
}

const STREAM_LINGER_MS = 1000;

function limitStreamLinger(
  socket: ZLinkBackendStreamSocket,
  deadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
): void {
  const remaining =
    deadline === undefined || deadline.signal.aborted
      ? 0
      : Math.max(0, deadline.wallTime.getTime() - Date.now());
  socket.lingerMs = Math.min(socket.lingerMs ?? STREAM_LINGER_MS, remaining);
}
