import type { ZLinkHandlerMessageType } from '../Common/HandlerMessageType';
import type {
  RoutingId,
  Type,
  ZLinkActor,
  ZLinkActorFactory,
  ZLinkEntrySpot,
  ZLinkHandlerFilter,
  ZLinkInstanceSpot,
  ZLinkMetricsOptions,
  ZLinkMessageContext,
  ZLinkPublishMessageContext,
  ZLinkRouteMessageContext,
  ZLinkSpot,
  ZLinkStreamCompressionOptions,
  ZLinkTimerOptions
} from '../../contracts';
import type { AutoHwmProfileValue } from '@zlink-systems/zlink';
import type { ZLinkMessageSerializer } from '../Codecs';
import type { ZLinkMessageTypeSelector } from '../Codecs';
import type { ZLinkApplicationJobQueueProfile, ZLinkDispatchOptions } from '../Dispatch';
import type { ZLinkLocationStore, ZLinkRelocationStore } from '../Locations';
import type { ZLinkNetworkOptions } from './Builders';
import type { ZLinkLocationOptionValues } from '../RouteMesh';
import { ZLinkSpotRelocationCoordinationMode, ZLinkUserSpotExecutionMode } from './ObjectRoles';

declare const zlinkRelocationConfigurationBrand: unique symbol;

export type ZLinkRelocationConfiguration<T> = (
  | { readonly kind: 'disabled' }
  | { readonly kind: 'recreate' }
  | { readonly kind: 'snapshot'; readonly adapterType: Type }
) & { readonly [zlinkRelocationConfigurationBrand]?: T };

export interface ZLinkActorFactoryConfiguration {}

export interface ZLinkUserSpotFactoryConfiguration {
  readonly stableTypeLimit?: number;
  readonly executionMode: ZLinkUserSpotExecutionMode;
  readonly relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode;
}

export interface ZLinkInstanceSpotFactoryConfiguration {
  readonly stableTypeLimit?: number;
}

export interface ZLinkFrameworkRegistration {
  readonly network: ZLinkNetworkOptions;
  readonly applicationVersion: bigint;
  readonly maintenanceWave?: string;
  readonly messageSerializers: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly codecs: ZLinkCodecRegistration;
  /** Default request timeout; normalization alone supplies it when the options omit it. */
  readonly requestTimeoutMs: number;
  readonly actorFactories: ReadonlyMap<string, Type>;
  readonly actorTransferTimeoutMs?: number;
  readonly messageFollowDurationMs: number;
  readonly sessionReplacementCallbackTimeoutMs: number;
  readonly spotFactories: ReadonlySet<Type<ZLinkSpot>>;
  readonly channels: ReadonlyMap<string, ZLinkChannelOptions>;
  readonly channelClients: ReadonlySet<string>;
  readonly fanoutPublishers: ReadonlySet<string>;
  readonly routeChannels: ReadonlySet<string>;
  readonly routeChannelOptions: ReadonlyMap<string, ZLinkRouteChannelOptions>;
  readonly streamNodes: ReadonlyMap<string, ZLinkStreamNodeOptions>;
  readonly admissionQueueRoute?: { readonly meshName: string; readonly spotId: string };
  readonly streamCompression?: ZLinkStreamCompressionOptions;
  readonly spotNodes: ReadonlyMap<string, ZLinkSpotNodeOptions>;
  readonly spotPublisherClients: ReadonlySet<string>;
  readonly filterTypes: readonly Type<ZLinkHandlerFilter>[];
  readonly worker?: ZLinkWorkerOptions;
  readonly dispatch?: ZLinkDispatchOptions;
  readonly metrics?: ZLinkMetricsOptions;
  readonly coreHwm?: ZLinkCoreHwmOptions;
  readonly applicationJobQueue?: ZLinkApplicationJobQueueOptions;
  readonly locations: ZLinkLocationRegistration;
}

/** Core-owned aggregate high-water sizing applied before Framework sockets open. */
export interface ZLinkCoreHwmOptions {
  readonly profile?: AutoHwmProfileValue;
  readonly memoryLimitBytes?: bigint;
  readonly budgetBytes?: bigint;
}

/** Host-instance queued-job sizing, independent from the Core byte budget. */
export interface ZLinkApplicationJobQueueOptions {
  readonly profile?: ZLinkApplicationJobQueueProfile;
  readonly maxQueuedApplicationJobs?: bigint;
  readonly pauseThresholdPercent?: number;
  readonly resumeThresholdPercent?: number;
}

export interface ZLinkLocationRegistration {
  readonly useInMemoryStores: boolean;
  readonly storeInstance?: ZLinkLocationStore;
  readonly relocationStoreInstance?: ZLinkRelocationStore;
  readonly options: Partial<ZLinkLocationOptionValues>;
}

/**
 * CPU worker-thread pool settings. I/O workers do not consume this pool.
 * `minThreads` keeps a warm baseline, `maxThreads` bounds active CPU jobs,
 * `idleTimeoutMs` reclaims workers above the baseline. The registration
 * normalizer supplies defaults when a JavaScript caller omits a field.
 */
export interface ZLinkWorkerOptions {
  readonly minThreads: number;
  readonly maxThreads: number;
  readonly idleTimeoutMs: number;
}

export interface ZLinkCodecSerializerRegistration {
  readonly contentType: string;
  readonly serializer: ZLinkMessageSerializer;
  readonly canSerialize?: ZLinkMessageTypeSelector;
}

export interface ZLinkStreamCodecRegistration {
  readonly contentType: string;
  readonly codec: unknown;
}

export interface ZLinkCodecRegistration {
  readonly serializers: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly streamCodecs: ReadonlyMap<string, unknown>;
}

export interface ZLinkCodecRegistryOptions {
  readonly serializers?: readonly ZLinkCodecSerializerRegistration[];
  readonly streamCodecs?: readonly ZLinkStreamCodecRegistration[];
}

export interface ZLinkFrameworkRegistrationOptions {
  readonly network?: Partial<ZLinkNetworkOptions>;
  readonly applicationVersion?: bigint;
  readonly maintenanceWave?: string;
  readonly codecs?: ZLinkCodecRegistryOptions;
  readonly requestTimeoutMs?: number;
  readonly spotFactories?: readonly Type<ZLinkSpot>[];
  readonly actorTransferTimeoutMs?: number;
  /** How long Message Follow relays messages from a previous owner. Defaults to 30000 ms. */
  readonly messageFollowDurationMs?: number;
  /** Maximum time a replaced Session callback may run before the connection is closed. Defaults to 30000 ms. */
  readonly sessionReplacementCallbackTimeoutMs?: number;
  readonly channels?: Readonly<Record<string, ZLinkChannelOptions>>;
  readonly routeChannels?: readonly (string | ZLinkRouteChannelOptions)[];
  readonly streamNodes?: Readonly<Record<string, ZLinkStreamNodeOptions>>;
  readonly streamCompression?: ZLinkStreamCompressionOptions;
  readonly spotNodes?:
    | readonly (string | ZLinkSpotNodeRegistrationOptions)[]
    | Readonly<Record<string, ZLinkSpotNodeOptions>>;
  readonly spotPublisherClients?: readonly string[];
  readonly filters?: readonly Type<ZLinkHandlerFilter>[];
  readonly worker?: ZLinkWorkerOptions;
  readonly dispatch?: ZLinkDispatchOptions;
  readonly metrics?: ZLinkMetricsOptions;
  readonly coreHwm?: ZLinkCoreHwmOptions;
  readonly applicationJobQueue?: ZLinkApplicationJobQueueOptions;
  readonly locations?: {
    readonly useInMemoryStores?: boolean;
    readonly storeInstance?: ZLinkLocationStore;
    readonly relocationStoreInstance?: ZLinkRelocationStore;
    readonly options?: Partial<ZLinkLocationOptionValues>;
  };
}

export interface ZLinkChannelOptions {
  readonly routingId?: string;
  readonly routingIdPrefix?: string;
  readonly noDrop?: boolean;
  readonly sendTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly client?: ZLinkClientCapabilityOptions;
  readonly publisher?: ZLinkPublisherCapabilityOptions;
  readonly routeMesh?: ZLinkRouteMeshChannelOptions;
  readonly publishHandlers?: readonly ZLinkChannelPublishHandlerRegistration[];
  readonly subscriptions?: readonly string[];
  readonly requestHandlers?: readonly ZLinkChannelRequestHandlerRegistration[];
  readonly sendHandlers?: readonly ZLinkChannelSendHandlerRegistration[];
  readonly server?: {
    readonly bind?: string;
    readonly bindHost?: string;
    readonly advertiseHost?: string;
    readonly port?: number;
    readonly routingId?: string;
    readonly weight?: number;
    readonly sendHighWaterMark?: number;
    readonly receiveHighWaterMark?: number;
    readonly maxMessageSize?: number;
  };
  readonly subscriber?: ZLinkClientCapabilityOptions;
}

export interface ZLinkClientCapabilityOptions {
  readonly manualConnections?: readonly string[];
  readonly sendHighWaterMark?: number;
  readonly receiveHighWaterMark?: number;
  readonly maxMessageSize?: number;
}

export interface ZLinkPublisherCapabilityOptions {
  readonly bind?: string;
  readonly bindHost?: string;
  readonly advertiseHost?: string;
  readonly port?: number;
}

export interface ZLinkRouteMeshChannelOptions {
  readonly requestTimeoutMs?: number;
  readonly bind?: string;
  readonly manualConnections?: readonly string[];
  readonly routingId?: string;
  readonly routingIdPrefix?: string;
  readonly weight?: number;
  readonly sendHighWaterMark?: number;
  readonly receiveHighWaterMark?: number;
  readonly sendHandlers?: readonly ZLinkRouteChannelSendHandlerRegistration[];
  readonly requestHandlers?: readonly ZLinkRouteChannelRequestHandlerRegistration[];
  readonly handlers?: readonly ZLinkRouteChannelHandlerOptions[];
}

export interface ZLinkRouteChannelOptions {
  readonly routerChannelId: string;
  readonly requestTimeoutMs?: number;
  readonly bind?: string;
  readonly manualConnections?: readonly string[];
  readonly routingId?: string;
  readonly routingIdPrefix?: string;
  readonly weight?: number;
  readonly sendHighWaterMark?: number;
  readonly receiveHighWaterMark?: number;
  readonly sendHandlers?: readonly ZLinkRouteChannelSendHandlerRegistration[];
  readonly requestHandlers?: readonly ZLinkRouteChannelRequestHandlerRegistration[];
  readonly handlers?: readonly ZLinkRouteChannelHandlerOptions[];
}

export interface ZLinkConnectTokenVerificationOptions {
  readonly enabled?: boolean;
  readonly key?: Uint8Array;
  readonly previousKey?: Uint8Array;
  readonly protocolId?: bigint;
  readonly spotAddress?: string;
}

export interface ZLinkStreamNodeOptions {
  readonly fallbackEndpoint?: string;
  readonly connectTokenVerification?: ZLinkConnectTokenVerificationOptions;
  readonly authenticationPacketName?: string;
  readonly maxConcurrentAuthentications?: number;
  readonly authenticationRetryDelayMs?: number;
  readonly admissionQueueEnabled?: boolean;
  readonly admissionQueueKey?: string;
  readonly admissionQueuePreviousKey?: string;
  readonly admissionQueueMeshName?: string;
  readonly admissionGlobalLimit?: number;
  readonly heartbeatIntervalMs?: number;
  readonly heartbeatTimeoutMs?: number;
  readonly idleTimeoutMs?: number;
  readonly bind?: string;
  readonly bindHost?: string;
  readonly advertiseHost?: string;
  readonly port?: number;
  readonly maxMessageSize?: number;
  readonly actorDispatchEnabled?: boolean;
  readonly tlsServer?: ZLinkStreamTlsServerOptions;
  readonly session?: Type;
}

export interface ZLinkStreamTlsServerOptions {
  readonly certificatePath: string;
  readonly keyPath: string;
  readonly requireClientCertificate?: boolean;
}

export interface ZLinkSpotNodeRegistrationOptions extends ZLinkSpotNodeOptions {
  readonly name: string;
}

export interface ZLinkSpotNodeOptions {
  readonly objectRole?: 'client' | 'server';
  readonly placementWeight?: number;
  readonly actorLimit?: number;
  readonly spotLimit?: number;
  readonly activationConcurrencyLimit?: number;
  readonly instanceSpotIdleTimeoutMs?: number;
  readonly routingId?: string;
  readonly routingIdPrefix?: string;
  readonly router?: ZLinkSpotRouterCapabilityOptions;
  readonly pubSub?: ZLinkSpotPubSubCapabilityOptions;
  readonly entrySpotType?: Type<ZLinkEntrySpot>;
  readonly entrySpotActorType?: string;
  readonly spotFactories?: readonly Type<ZLinkSpot>[];
  readonly spotFactoryRegistrations?: Readonly<
    Record<
      string,
      ZLinkObjectFactoryRegistration<ZLinkSpot, ZLinkSpot, ZLinkUserSpotFactoryConfiguration>
    >
  >;
  readonly instanceSpotFactories?: Readonly<Record<string, Type<ZLinkInstanceSpot>>>;
  readonly instanceSpotFactoryRegistrations?: Readonly<
    Record<
      string,
      ZLinkObjectFactoryRegistration<
        ZLinkInstanceSpot,
        ZLinkInstanceSpot,
        ZLinkInstanceSpotFactoryConfiguration
      >
    >
  >;
  readonly actorFactories?: Readonly<Record<string, Type> | Map<string, Type>>;
  readonly actorFactoryRegistrations?: Readonly<
    Record<
      string,
      ZLinkObjectFactoryRegistration<ZLinkActor, ZLinkActorFactory, ZLinkActorFactoryConfiguration>
    >
  >;
  readonly meshChannels?: Readonly<Record<string, ZLinkMeshChannelOptions>>;
  readonly routeSendHandlers?: readonly ZLinkRouteMeshSendHandlerRegistration[];
  readonly routeRequestHandlers?: readonly ZLinkRouteMeshRequestHandlerRegistration[];
  readonly requestTimeoutMs?: number;
  readonly entrySpotTimerHandlers?: readonly ZLinkEntrySpotTimerHandlerRegistration[];
  readonly entrySpotPacketHandlers?: readonly ZLinkEntrySpotPacketHandlerRegistration[];
  readonly entrySpotSubscriptionHandlers?: readonly ZLinkEntrySpotSubscriptionHandlerRegistration[];
  readonly entrySpotActorSendHandlers?: readonly ZLinkEntrySpotActorSendHandlerRegistration[];
  readonly entrySpotActorRequestHandlers?: readonly ZLinkEntrySpotActorRequestHandlerRegistration[];
  readonly spotTimerHandlers?: readonly ZLinkSpotTimerHandlerRegistration[];
  readonly spotPacketHandlers?: readonly ZLinkSpotPacketHandlerRegistration[];
  readonly spotSubscriptionHandlers?: readonly ZLinkSpotSubscriptionHandlerRegistration[];
  readonly spotActorSendHandlers?: readonly ZLinkSpotActorSendHandlerRegistration[];
  readonly spotActorRequestHandlers?: readonly ZLinkSpotActorRequestHandlerRegistration[];
}

export interface ZLinkObjectFactoryRegistration<T, TImplementation = T, TOptions = unknown> {
  readonly implementation: Type<TImplementation>;
  readonly options?: TOptions;
  readonly relocation: ZLinkRelocationConfiguration<T>;
}

export interface ZLinkMeshChannelOptions {
  readonly client?: boolean;
  readonly server?: boolean;
  readonly weight?: number;
  readonly sendHandlers?: readonly ZLinkMeshSendHandlerRegistration[];
  readonly requestHandlers?: readonly ZLinkMeshRequestHandlerRegistration[];
}

export interface ZLinkMeshSendHandlerRegistration {
  readonly packetName: string;
  readonly handlerType: Type;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkMeshRequestHandlerRegistration {
  readonly packetName: string;
  readonly handlerType: Type;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkRouteMeshSendHandlerRegistration {
  readonly packetName: string;
  readonly handlerType: Type;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkRouteMeshRequestHandlerRegistration {
  readonly packetName: string;
  readonly handlerType: Type;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkEntrySpotTimerHandlerRegistration {
  readonly entrySpotType: Type<ZLinkEntrySpot>;
  readonly handlerType: Type;
  readonly name: string;
  readonly periodMs: number;
  readonly options?: ZLinkTimerOptions;
}

export interface ZLinkEntrySpotPacketHandlerRegistration {
  readonly entrySpotType: Type<ZLinkEntrySpot>;
  readonly handlerType: Type;
  readonly packetName?: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkEntrySpotSubscriptionHandlerRegistration {
  readonly entrySpotType: Type<ZLinkEntrySpot>;
  readonly handlerType: Type;
  readonly channelName: string;
  readonly topic: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkEntrySpotActorSendHandlerRegistration {
  readonly entrySpotType: Type<ZLinkEntrySpot>;
  readonly actorType: Type<ZLinkActor>;
  readonly handlerType: Type;
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkEntrySpotActorRequestHandlerRegistration {
  readonly entrySpotType: Type<ZLinkEntrySpot>;
  readonly actorType: Type<ZLinkActor>;
  readonly handlerType: Type;
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkSpotTimerHandlerRegistration {
  readonly spotType: Type<ZLinkSpot>;
  readonly handlerType: Type;
  readonly name: string;
  readonly periodMs: number;
  readonly options?: ZLinkTimerOptions;
}

export interface ZLinkSpotPacketHandlerRegistration {
  readonly spotType: Type<ZLinkSpot>;
  readonly handlerType: Type;
  readonly packetName?: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkSpotSubscriptionHandlerRegistration {
  readonly spotType: Type<ZLinkSpot>;
  readonly handlerType: Type;
  readonly channelName: string;
  readonly topic: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkSpotActorSendHandlerRegistration {
  readonly spotType: Type<ZLinkSpot>;
  readonly actorType: Type<ZLinkActor>;
  readonly handlerType: Type;
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkSpotActorRequestHandlerRegistration {
  readonly spotType: Type<ZLinkSpot>;
  readonly actorType: Type<ZLinkActor>;
  readonly handlerType: Type;
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkSpotRouterCapabilityOptions {
  readonly bind?: string;
  readonly bindHost?: string;
  readonly advertiseHost?: string;
  readonly port?: number;
  readonly manualConnections?: readonly string[];
  readonly manualPeerConnections?: readonly ZLinkSpotRouterPeerConnectionOptions[];
  readonly routingId?: string;
  readonly sendHighWaterMark?: number;
  readonly receiveHighWaterMark?: number;
  readonly receiveTimeoutMs?: number;
}

export interface ZLinkSpotRouterPeerConnectionOptions {
  readonly peerRid: RoutingId;
  readonly endpoint: string;
}

export interface ZLinkSpotPubSubCapabilityOptions {
  readonly bind?: string;
  readonly manualConnections?: readonly string[];
  readonly routingId?: string;
}

export interface ZLinkRouteChannelHandlerOptions {
  readonly kind: 'send' | 'request';
  readonly packetName: string;
  readonly handler: ZLinkRouteChannelSendHandler | ZLinkRouteChannelRequestHandler;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkRouteChannelSendHandlerRegistration {
  readonly packetName: string;
  readonly handler: ZLinkRouteChannelSendHandler;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkRouteChannelRequestHandlerRegistration {
  readonly packetName: string;
  readonly handler: ZLinkRouteChannelRequestHandler;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkChannelPublishHandlerRegistration {
  readonly packetName: string;
  readonly handler: ZLinkChannelPublishHandler;
  readonly messageType?: ZLinkHandlerMessageType;
}

export interface ZLinkChannelRequestHandlerRegistration {
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly handler?: {
    handle(payload: unknown, context: ZLinkMessageContext): unknown | Promise<unknown>;
  };
  readonly handlerType?: Type;
}

export interface ZLinkChannelSendHandlerRegistration {
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly handler?: {
    handle(payload: unknown, context: ZLinkMessageContext): void | Promise<void>;
  };
  readonly handlerType?: Type;
}

export interface ZLinkChannelPublishHandler {
  handle(payload: unknown, context: ZLinkPublishMessageContext): void | Promise<void>;
}

export interface ZLinkRouteChannelSendHandler {
  handle(payload: unknown, context: ZLinkRouteMessageContext): void | Promise<void>;
}

export interface ZLinkRouteChannelRequestHandler {
  handle(payload: unknown, context: ZLinkRouteMessageContext): unknown | Promise<unknown>;
}
