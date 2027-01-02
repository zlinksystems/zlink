import type { ServiceMetadataWire } from '../../foundation/service-metadata-codec';
import type {
  ServiceActorRouteFence,
  ServiceSpotRouteFence,
  ServiceSessionRelocationSeal
} from '../../foundation/service-stateful-wire-codec';
import type { PendingOperation } from '../../foundation/operation-registry';
import type { RequestRuntime } from '../../foundation/request-runtime';
import type {
  RequestResult,
  SubmitResult,
  ZLinkBackendMessageLike,
  ZLinkBackendMonitorEventType,
  ZLinkBackendReceived,
  ZLinkBackendTopicMessage
} from '../runtime-values';
import type { CoreHwmBudgetSnapshot, ReceiveFlowState } from '@zlink-systems/zlink';
import { type ZLinkBackendRecvFlags, type ZLinkBackendSendFlags } from '../runtime-values';
export * from '../runtime-values';
type MessageLike = ZLinkBackendMessageLike;
type Received = ZLinkBackendReceived;
type TopicMessage = ZLinkBackendTopicMessage;
type MonitorEventType = ZLinkBackendMonitorEventType;
import type {
  MeshNodeRuntimeState,
  MeshNodeStatus,
  MeshOperationId,
  MeshPeerEntry,
  MeshPublisher,
  ReadyBatch,
  ReadyRecord,
  ReceiveBatch,
  ServiceSpot,
  StreamSessionService
} from '../../foundation/service-runtime-contracts';
import type { RoutingId } from '../../../contracts';
import type { ZLinkCoreHwmOptions } from '../../../contracts/Configuration';
import type { ZLinkSubmitResult } from '../../messaging/submission-result';
import type { ZLinkMeshCompletionHandler } from '../mesh-completion-table';
import type { Message } from '../../../contracts/Common/Message';
import type { ZLinkBoundSessionSubmission } from '../../streams/bound-session-response-target';
import type { ServiceBoundSessionSubmissionReservation } from '../../foundation/service-stateful-runtime';
import type {
  ServiceSpotMessageFollowSeal,
  ServiceUserSpotOperationHandler,
  ServiceUserSpotOperationResult
} from '../../foundation/service-stateful-runtime';
import type { ServiceApplicationPayload } from '../../foundation/service-wire-m6a-codec';
import type {
  ServiceActorCreateRecord,
  ServiceDirectSpotRouteFence,
  ServiceInstanceRouteFence,
  ServiceInstanceColdActivationTarget,
  ServiceUserSpotCloseRecord,
  ServiceUserSpotCreateRecord
} from '../../foundation/service-stateful-wire-codec';
export const ZLINK_BACKEND_SPOT_ROUTE_BRIDGE_ROUTE_WITH_CHANNEL_INBOUND = 0x00000003;

export type ZLinkBackendMeshNodeStatus = MeshNodeStatus;
export type ZLinkBackendMeshPeerEntry = MeshPeerEntry;

export type ZLinkBackendObjectPlacement =
  | {
      readonly kind: 'selected';
      readonly target: {
        readonly targetNodeRid: string;
        readonly targetNodeGeneration: bigint;
        readonly descriptorVersion: string;
      };
    }
  | { readonly kind: 'unsupported' }
  | { readonly kind: 'capacity' }
  | { readonly kind: 'unavailable' };

export type ZLinkBackendRequestSourceAcceptance = (
  nodeRid: string,
  nodeGeneration: bigint,
  nodeRidStorageHex: string,
  signal?: AbortSignal
) =>
  | import('../../locations/request-source-resolver').ZLinkRequestSourceFence
  | undefined
  | Promise<import('../../locations/request-source-resolver').ZLinkRequestSourceFence | undefined>;

export type ZLinkBackendRouteMeshPeerVisitor = (
  index: number,
  routingId: string,
  state: MeshPeerEntry['state'],
  channels: readonly { readonly name: string; readonly weight: number }[] | undefined
) => boolean;

export interface ZLinkBackendMeshNode {
  /**
   * True when this node's channel send/request encoders accept the channel
   * envelope already packed into one service multipart frame
   * (`encodeChannelMultipartApplicationPayload`). Other nodes receive the
   * header and payload as separate parts.
   */
  readonly acceptsPackedChannelFrames?: true;
  setRequestRuntime?(requests: RequestRuntime): void;
  deferBindingSeal?(
    request: import('../../foundation/service-stateful-wire-codec').ServiceSessionRelocationSeal,
    resume: () => void
  ): boolean;
  readonly sessionOrder?: import('../../foundation/bound-session-order').BoundSessionOrder;
  takeRelocatedTerminalReservation?(operation: {
    readonly high: bigint;
    readonly low: bigint;
  }): ServiceBoundSessionSubmissionReservation | undefined;
  waitForSessionBindingEgress?(request: ServiceSessionRelocationSeal): Promise<void> | undefined;
  setTargetCandidateEligibility?(
    eligible: (nodeRoutingId: string, generation: bigint) => boolean
  ): void;
  refreshTargetCandidates?(): void;
  acceptRelocatedActorTerminal?(
    operation: { readonly high: bigint; readonly low: bigint },
    replyRouteId: bigint,
    result: import('../../foundation/service-stateful-runtime').ServiceStatefulResult
  ): Promise<'terminalReceived'> | 'terminalReceived' | 'alreadyTerminal' | undefined;
  readonly routingId?: RoutingId;
  cancelPendingOperations?(reason: unknown): void;
  completeClosedInstance?(spotId: string, objectGeneration: bigint): void;
  setDispatchErrorReporter?(
    reporter: import('../../channels/dispatch-error-reporter').ZLinkDispatchErrorReporter,
    meshName: string
  ): void;
  setDefaultRequestTimeoutMs?(timeoutMs: number): void;
  setSessionOwnerDescriptors?(
    source: import('../../foundation/service-stateful-runtime').ServiceSessionOwnerDescriptors
  ): void;
  /** Takes the current lease of each Session owner from the polled live descriptors. */
  refreshSessionOwnerLeases?(
    descriptors: readonly import('../../../contracts/Locations/Rows').ZLinkMeshNodeDescriptor[]
  ): void;
  attachStoreContacts?(
    contacts?: import('../../locations/mesh-store-contacts').ZLinkMeshStoreContacts
  ): void;
  renewConfirmationProbes?(nowMs?: number): void;
  setRoutingId(routingId: unknown): void;
  setBind(endpoint: string): void;
  setAdvertiseHost(host: string): void;
  start(serviceState?: 'preparing' | 'serving'): void;
  markServiceReady?(): Promise<void>;
  setMailboxRecordDroppedHandler?(
    handler: (record: {
      readonly kind: 'spot_multicast' | 'actor_control' | 'actor_binding';
      readonly owner: string;
    }) => void
  ): void;
  setProtocolErrorHandler?(
    handler: (record: {
      readonly sourceNodeRid: string;
      readonly request: boolean;
      readonly replied: boolean;
      readonly command?: number;
    }) => void
  ): void;
  setMessageFollowHandler?(
    handler: (
      record: import('../../foundation/service-stateful-wire-codec').ServiceMessageFollowRecord
    ) => void
  ): void;
  sendMessageFollowNotification?(
    targetNodeRid: string,
    record: Omit<
      import('../../foundation/service-stateful-wire-codec').ServiceMessageFollowRecord,
      'kind'
    >
  ): Promise<boolean>;
  shutdown(timeoutMs: number, computeLingerMs?: () => number): Promise<RequestResult>;
  publishDraining?(): Promise<void>;
  setLingerMs?(lingerMs: number): void;
  close(computeLingerMs?: () => number): Promise<void>;
  addChannelName(name: string): void;
  setChannelWeight(name: string, weight: number): Promise<void>;
  setPlacementWeight(weight: number): Promise<void>;
  configureObjectPlacement(options: {
    readonly role: 'none' | 'client' | 'server';
    readonly placementWeight: number;
    readonly activeCapacityLimit: number;
    readonly pendingCapacityLimit: number;
    readonly statefulCapabilities: readonly import('../../foundation/service-topology-registry').ServiceStatefulCapability[];
    readonly spotTypes: readonly string[];
    readonly maintenanceWave?: string;
  }): void;
  selectObjectPlacement(
    stableType: string,
    excluded?: (rid: string, generation: bigint) => boolean
  ): ZLinkBackendObjectPlacement;
  instanceSpotPlacementTypes?(): readonly string[];
  sendToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    parts: ZLinkBackendMessageLike | readonly ZLinkBackendMessageLike[],
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>
  ): Promise<SubmitResult>;
  requestToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    parts: ZLinkBackendMessageLike | readonly ZLinkBackendMessageLike[],
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): MeshOperationId;
  sendToInstanceSpot(
    route: ServiceInstanceRouteFence,
    parts: MessageLike | readonly MessageLike[],
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>,
    instanceIntent?: boolean
  ): Promise<SubmitResult>;
  requestInstanceSpot(
    route: ServiceInstanceRouteFence,
    parts: MessageLike | readonly MessageLike[],
    timeoutMs?: number,
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>,
    instanceIntent?: boolean,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    completion?: ZLinkMeshCompletionHandler
  ): MeshOperationId;
  registerUserSpotOperationHandler(handler: ServiceUserSpotOperationHandler): void;
  requestUserSpotCreate(
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCreateRecord, 'kind' | 'correlation' | 'operation'> & {
      readonly operation?: { readonly high: bigint; readonly low: bigint };
    },
    payload: ServiceApplicationPayload,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult>;
  requestUserSpotClose(
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCloseRecord, 'kind' | 'correlation' | 'operation'>,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult>;
  sendActorDestroy(fence: ServiceActorRouteFence): Promise<void>;
  requestActorCreate(
    targetNodeRid: string,
    request: Omit<ServiceActorCreateRecord, 'kind' | 'correlation'>,
    payload: ServiceApplicationPayload,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult>;
  connectPeer(options: {
    readonly endpoint: string;
    readonly expectedRid?: unknown;
    readonly expectedSecurityIdentity?: string;
    readonly expectedLifecycleGeneration?: bigint;
  }): Promise<bigint>;
  removePeerConnection(intentId: bigint): void;
  disconnectPeer(peerRid: unknown, lifecycleGeneration: bigint): void;
  replaceDiscoveredNotRequiredPeers?(
    peers: readonly {
      readonly nodeRoutingId: string;
      readonly lifecycleGeneration: bigint;
      readonly descriptorRevision: bigint;
      readonly endpoint: string;
    }[]
  ): void;
  onPeerDisconnected?(
    handler: (
      nodeRoutingId: string,
      endpoint: string | undefined,
      lifecycleGeneration: bigint
    ) => void
  ): void;
  forgetPeer?(nodeRoutingId: string, lifecycleGeneration: bigint): void;
  expectPeer?(peer: {
    readonly nodeRoutingId: string;
    readonly endpoint: string;
    readonly securityIdentity?: string;
    readonly lifecycleGeneration: bigint;
    /** Location reports this lifecycle's host as relocating, relocated or draining. */
    readonly hostDraining?: boolean;
  }): void;
  markManualPeerRoutingId?(nodeRoutingId: string): void;
  updateLiveDiscoveryPeers?(liveNodeRids: ReadonlySet<string>): void;
  onMonitoringStateChanged?(listener: () => void): () => void;
  /**
   * Installs the source request owner check the first accepting owner runs on Actor and Spot
   * ingress (Location runtime §9.3). Undefined from the check ends the request Unavailable.
   */
  setRequestSourceAcceptance?(acceptance: ZLinkBackendRequestSourceAcceptance): void;
  isObjectClientNodeDirectTarget?(targetRid: unknown): boolean;
  observePeerRoute?(
    targetRid: unknown
  ): import('../../foundation/durable-service-request').PeerRouteObservation;
  hasPeerRouteOrConnectionIntent?(targetRid: unknown, endpoint: string): boolean;
  isPeerRouteReady?(targetRid: unknown, lifecycleGeneration?: bigint): boolean;
  retainsPeerAdmission?(targetRid: unknown, lifecycleGeneration?: bigint): boolean;
  retireEndedAdmission?(targetRid: unknown, lifecycleGeneration?: bigint): void;
  setEndedAdmissionRemovedObserver?(
    observer?: (nodeRoutingId: string, lifecycleGeneration: bigint) => void
  ): void;
  retireMissingManualPeerAdmissions?(
    isDescriptorMissingFromScan: (nodeRoutingId: string, lifecycleGeneration: bigint) => boolean
  ): void;
  waitForPeerRoute?(
    targetRid: unknown,
    lifecycleGeneration: bigint,
    deadlineUnixMs: bigint,
    signal?: AbortSignal
  ): Promise<void>;
  sendToNode(
    targetRid: unknown,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number }
  ): SubmitResult | Promise<SubmitResult>;
  /**
   * Sends service-wire infrastructure frames directly to a peer. Relocation
   * Prepare may add NODE-INTERNAL sideband frames after its canonical frame.
   */
  sendInfrastructureControl?(
    targetRid: unknown,
    record: Uint8Array | readonly Uint8Array[]
  ): Promise<SubmitResult>;
  sendInfrastructureControlFrames?(
    targetRid: unknown,
    frames: readonly Uint8Array[]
  ): Promise<SubmitResult>;
  /**
   * Sends a service-wire infrastructure request directly through Core and
   * returns the raw reply frames. Relocation Prepare uses this leg so Ready
   * remains the reply to the same native request sequence.
   */
  requestInfrastructureControlFrames?(
    targetRid: unknown,
    frames: readonly Uint8Array[],
    options?: {
      readonly timeoutMs?: number;
      readonly targetNodeGeneration?: bigint;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly signal?: AbortSignal;
      readonly onSubmitted?: (signal: AbortSignal) => Promise<void>;
    }
  ): Promise<readonly Uint8Array[]>;
  requestToNode(
    targetRid: unknown,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      applicationMetadata?: ServiceMetadataWire;
      onAdmitted?: () => void;
    },
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId;
  sendToChannel(
    channelName: string,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number }
  ): Promise<SubmitResult>;
  requestToChannel(
    channelName: string,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      applicationMetadata?: ServiceMetadataWire;
      onAdmitted?: () => void;
    },
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId;
  status(): MeshNodeStatus;
  peers(): MeshPeerEntry[];
  routeMeshState(): MeshNodeRuntimeState;
  // The previous peer order is a traversal hint. Borrowed channels are valid
  // only during the synchronous callback. An index of -1 has no position in
  // the hinted order. A false callback result stops the visit.
  visitRouteMeshPeers(
    order: readonly { readonly nodeRid: string }[] | undefined,
    visit: ZLinkBackendRouteMeshPeerVisitor
  ): number;
  createPublisher(): MeshPublisher;
  createSpot(): ServiceSpot;
  entrySpot(): ServiceSpot;
  getOrCreateSpot(routingId: unknown): { readonly spot: ServiceSpot; readonly created: boolean };
  instanceSpotApplicationTarget?(spotId: string):
    | {
        readonly stableType: string;
        readonly objectGeneration: bigint;
      }
    | undefined;
  registerInstanceIntent?(
    instanceType: string,
    route: import('../../foundation/service-stateful-wire-codec').ServiceInstanceRouteFence
  ): void;
  restoreUserSpotAuthority?(
    spotId: string,
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint
  ): ServiceSpot;
  restoreSpotAuthority?(
    spotId: string,
    objectKind: 'user_spot' | 'instance_spot',
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint
  ): ServiceSpot;
  createActor(actorId: string, parts?: MessageLike | readonly MessageLike[]): ZLinkBackendActorRef;
  restoreActorAuthority?(
    actorId: string,
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint,
    spotId: string | undefined,
    spotGeneration: bigint,
    membershipEpoch: bigint
  ): ZLinkBackendActorRef;
  discardRelocatedActor?(actor: ZLinkBackendActorRef): void;
  rememberRelocatedOwner?(
    owner: import('../../foundation/service-stateful-runtime').ServiceRelocatedOwner,
    durationMs: number
  ): void;
  setActorJoinIngressRouter?(
    route: import('../../foundation/service-stateful-runtime').ZLinkActorJoinIngressRouter
  ): void;
  setObjectIngressOpen?(open: () => boolean): void;
  setRelocationRequestAdmission?(
    resolve: import('../../foundation/service-stateful-runtime').ServiceRelocationRequestAdmissionResolver
  ): void;
  setActorMessageFollowResolver?(
    resolver: (
      fence: import('../../foundation/service-stateful-wire-codec').ServiceActorRouteFence
    ) => boolean
  ): void;
  actorSessionBinding?(
    actor: ZLinkBackendActorRef
  ): import('../../foundation/service-stateful-registry').ServiceSessionBinding | undefined;
  retireActorSessionBinding?(
    binding: import('../../foundation/service-stateful-registry').ServiceSessionBinding
  ): void;
  restoreActorSessionBinding?(
    actor: ZLinkBackendActorRef,
    sessionNodeRid: unknown,
    sessionRid: unknown,
    bindingGeneration: bigint,
    sessionOwner?: Pick<
      import('../../foundation/service-stateful-registry').ServiceSessionBinding,
      'sessionOwnerNodeGeneration' | 'sessionOwnerId' | 'sessionOwnerLeaseGeneration'
    >
  ): void;
  actorLookup(actorId: string): {
    readonly actor: ZLinkBackendActorRef;
    readonly spotId: unknown;
    readonly spotGeneration: bigint;
    readonly membershipEpoch: bigint;
  };
  destroyActor(actor: ZLinkBackendActorRef, timeoutMs?: number): MeshOperationId;
  rememberSpotRoute?(route: ServiceDirectSpotRouteFence): void;
  forgetSpotRoute?(
    spot: ServiceDirectSpotRouteFence['spot'],
    authorityOwnerGeneration: bigint,
    storeVersion?: string
  ): void;
  sealSpotMessageFollowIngress?(
    source: ServiceDirectSpotRouteFence
  ): ServiceSpotMessageFollowSeal | undefined;
  freezeSpotRelocationIngress?(
    seal: ServiceSpotMessageFollowSeal
  ): Promise<
    readonly import('../../foundation/service-stateful-wire-codec').ServiceWireFrozenRecord[]
  >;
  abortSpotMessageFollowIngress?(seal: ServiceSpotMessageFollowSeal): boolean;
  /** A null target consumes the committed seal without installing a Follow route. */
  commitSpotMessageFollowIngress?(
    seal: ServiceSpotMessageFollowSeal,
    target: (ServiceDirectSpotRouteFence & { readonly ownerId?: string }) | null,
    durationMs: number
  ): Promise<boolean>;
  joinActorSpot(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    request: ServiceApplicationPayload,
    timeoutMs?: number
  ): MeshOperationId;
  joinActorSpotCanonical(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    request: ServiceApplicationPayload,
    actorFence: {
      readonly targetNodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    },
    local: { readonly phase: 'admission'; readonly transferId: string },
    timeoutMs?: number
  ): MeshOperationId;
  joinActorEntrySpot(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    request: ServiceApplicationPayload,
    timeoutMs?: number,
    targetFence?: ServiceSpotRouteFence
  ): MeshOperationId;
  joinActorEntrySpotCanonical(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    request: ServiceApplicationPayload,
    actorFence: {
      readonly targetNodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    },
    local: { readonly phase: 'admission'; readonly transferId: string },
    timeoutMs?: number,
    targetFence?: ServiceSpotRouteFence
  ): MeshOperationId;
  sendToActor(
    actor: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      routeFence?: import('../../foundation/service-stateful-wire-codec').ServiceActorRouteFence;
      boundSession?: Omit<
        import('../../foundation/service-stateful-wire-codec').ServiceBoundSessionSource,
        'sequence'
      > & { readonly sequence?: bigint };
      relay?: import('../../foundation/service-stateful-wire-codec').ServiceActorRelay;
    }
  ): Promise<SubmitResult>;
  requestToActor(
    actor: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      applicationMetadata?: ServiceMetadataWire;
      onAdmitted?: () => void;
      submitted?: ZLinkBoundSessionSubmission;
      preSubmitAbortSignal?: AbortSignal;
      routeFence?: import('../../foundation/service-stateful-wire-codec').ServiceActorRouteFence;
      boundSession?: Omit<
        import('../../foundation/service-stateful-wire-codec').ServiceBoundSessionSource,
        'sequence'
      > & { readonly sequence?: bigint };
      relay?: import('../../foundation/service-stateful-wire-codec').ServiceActorRelay;
    },
    completion?: ZLinkMeshCompletionHandler
  ): MeshOperationId;
  actorSendToActor(
    source: ZLinkBackendActorRef,
    target: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number }
  ): Promise<SubmitResult>;
  actorRequestToActor(
    source: ZLinkBackendActorRef,
    target: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      applicationMetadata?: ServiceMetadataWire;
      onAdmitted?: () => void;
    }
  ): MeshOperationId;
  sendActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    parts: MessageLike | readonly MessageLike[],
    flags?: number
  ): Promise<SubmitResult>;
  closeActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs?: number
  ): MeshOperationId;
  leaveActor(
    actor: ZLinkBackendActorRef,
    expectedMembershipEpoch: bigint,
    expectedAuthorityOwnerGeneration: bigint,
    timeoutMs?: number
  ): MeshOperationId;
  setReadyHandler(handler: (readyDomains: number) => number): void;
  setCompletionHandler(handler: ZLinkMeshCompletionHandler): void;
  createReadyBatch(capacity: number): ReadyBatch;
  createReceiveBatch(messageCapacity: number, partCapacity: number): ReceiveBatch;
  drainReady(
    domains: number,
    batch: ReadyBatch,
    flags?: number
  ): {
    readonly ok: boolean;
    readonly hasResidue: boolean;
    readonly records: readonly ReadyRecord[];
  };
  createStreamSessionService(stream: unknown): StreamSessionService;
}

export enum ZLinkBackendSpotDispatchEvent {
  SubscribeReadable = 1,
  RoutedReadable = 2,
  TimerReadable = 3,
  ChannelReplyReadable = 4,
  ActorReadable = 5,
  ActorJoinReadable = 6,
  ActorLifecycleReadable = 7
}

export interface ZLinkBackendActorRef {
  readonly nodeRid: RoutingId;
  readonly actorId: string;
  readonly generation: bigint;
}

export interface ZLinkBackendActorSessionNode {
  sendActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    parts: readonly Message[],
    flags: number
  ): Promise<ZLinkSubmitResult>;
  closeActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void>;
}

export interface ZLinkBackendActorRecvInfo {
  readonly actor: ZLinkBackendActorRef;
  readonly sourceNodeRid: RoutingId;
  readonly sourceSessionRid: RoutingId;
  readonly requestId: bigint;
  readonly flags: number;
}

export interface ZLinkBackendSpotDispatchInfo {
  readonly event: ZLinkBackendSpotDispatchEvent;
  readonly subjectKind?: number;
  readonly subjectHandle?: bigint;
  readonly routed?: Received | null;
}

export interface ZLinkBackendSocketMonitorEvent {
  readonly nativeEvent: MonitorEventType;
  readonly readyEdge: boolean;
  readonly routingId?: unknown;
  readonly localAddr: string;
  readonly remoteAddr: string;
  /** Lossless native monitor value (Core exposes the full unsigned 64-bit field). */
  readonly value: bigint;
  /** Monotonic Core connection identity used to fence stale disconnect events. */
  readonly connectionId?: bigint;
}

export interface ZLinkBackendObject {
  readonly nativeInstance: unknown;
}

export interface ZLinkBackendContext extends ZLinkBackendObject {
  configureCoreHwm(options: ZLinkCoreHwmOptions | undefined): void;
  getCoreHwmBudgetSnapshot(): CoreHwmBudgetSnapshot;
  resetCoreHwmBudgetMetrics(): void;
  shutdown(): void;
  dispose(): Promise<void>;
}

export interface ZLinkBackendSocket extends ZLinkBackendObject {
  readonly lastEndpoint?: string;
  immediate?: boolean;
  lingerMs?: number;
  tcpKeepalive?: number;
  tcpKeepaliveIdle?: number;
  tcpKeepaliveInterval?: number;
  tcpKeepaliveCount?: number;
  tcpMaxrt?: number;
  bind(endpoint: string): void;
  setChannelName(channelName: string): void;
  dispose(): Promise<void>;
}

export interface ZLinkBackendConnectionAttempt {
  readonly endpoint: string;
  readonly state: number;
  readonly intentId?: bigint;
}

export interface ZLinkBackendConnectableSocket extends ZLinkBackendSocket {
  connect(endpoint: string): void;
  disconnect(endpoint: string): void;
  connectionAttemptsSnapshot(): readonly ZLinkBackendConnectionAttempt[];
}

export interface ZLinkBackendRequestSubmission {
  readonly result: SubmitResult;
  readonly admitted: Promise<void>;
  readonly reply: Promise<readonly Message[]>;
}

export interface ZLinkBackendDealerSocket extends ZLinkBackendConnectableSocket {
  setRoutingId(routingId: RoutingId): void;
  setEventLoopHandler?(handler: (receiveReady: boolean, connectReady: boolean) => void): void;
  peerWeight: number;
  sendHighWaterMark: number;
  receiveHighWaterMark: number;
  receiveTimeoutMs: number;
  maxMessageSize: number;
  send(message: MessageLike | readonly MessageLike[]): Promise<void>;
  submitSend(
    message: MessageLike | readonly MessageLike[]
  ): import('../raw-binding-port').ZLinkRawSendSubmission;
  submitRequest(
    message: MessageLike | readonly MessageLike[],
    timeoutMs: number | undefined,
    deadlineMs?: number
  ): ZLinkBackendRequestSubmission;
  request(
    message: MessageLike | readonly MessageLike[],
    timeoutMs?: number,
    onAdmitted?: () => void,
    requestOperation?: undefined
  ): Promise<readonly Message[]>;
  request(
    message: MessageLike | readonly MessageLike[],
    timeoutMs: number | undefined,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
  ): void;
  recv(flags?: ZLinkBackendRecvFlags): Received | undefined;
}

export interface ZLinkBackendReplyOperation {
  message(message: unknown): ZLinkBackendReplyOperation;
  submit(): void;
}

export interface ZLinkBackendSendOperation {
  message(message: MessageLike): ZLinkBackendSendOperation;
  submit(): Promise<void>;
}

export interface ZLinkBackendRequestOperation {
  message(message: MessageLike): ZLinkBackendRequestOperation;
  timeout(timeoutMs: number): ZLinkBackendRequestOperation;
  submit(onAdmitted?: () => void): Promise<readonly Message[]>;
  submit(
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
  ): void;
}

export interface ZLinkBackendRouterSocket extends ZLinkBackendConnectableSocket {
  sendTimeout: number;
  setReceiveFlowState(state: ReceiveFlowState): void;
  /** Enables the native probe handshake for manually configured routes. */
  setProbe(enabled: boolean): void;
  /** A reconnect with the same peer RID replaces the pipe it left behind. */
  handover: boolean;
  peerWeight: number;
  sendHighWaterMark: number;
  receiveHighWaterMark: number;
  receiveTimeoutMs: number;
  maxMessageSize: number;
  setRoutingId(routingId: RoutingId): void;
  recv(flags?: ZLinkBackendRecvFlags): Received | undefined;
  send(routingId: RoutingId, message: Message | readonly Message[]): Promise<void>;
  request(
    routingId: RoutingId,
    message: Message | readonly Message[],
    timeoutMs?: number,
    onAdmitted?: () => void,
    requestOperation?: undefined
  ): Promise<readonly Message[]>;
  request(
    routingId: RoutingId,
    message: Message | readonly Message[],
    timeoutMs: number | undefined,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
  ): void;
  sendToSpot(
    targetNodeRid: RoutingId,
    targetSpotId: RoutingId,
    parts: readonly Message[],
    flags?: ZLinkBackendSendFlags
  ): Promise<void>;
  requestToSpot(
    targetNodeRid: RoutingId,
    targetSpotId: RoutingId,
    parts: readonly Message[],
    timeoutMs?: number,
    onAdmitted?: () => void,
    requestOperation?: undefined
  ): Promise<readonly Message[]>;
  requestToSpot(
    targetNodeRid: RoutingId,
    targetSpotId: RoutingId,
    parts: readonly Message[],
    timeoutMs: number | undefined,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
  ): void;
  disconnectPeer(routingId: RoutingId): void;
  /** Moves reply parts to storage that repeated submits share instead of copying. */
  retainReply?(
    parts: readonly (Message | Buffer | Uint8Array | string)[]
  ): readonly (Message | Buffer | Uint8Array | string)[];
  /** Calls `handler` while a refused reply may have room; undefined ends the watch. */
  setWritableHandler?(handler: (() => void) | undefined): void;
  /** Ends the peer connection unless the RID already has another one or none. */
  disconnectRoute?(routingId: unknown, routeGeneration: bigint | undefined): boolean;
  reply(routingId: RoutingId, replyToken: unknown): ZLinkBackendReplyOperation;
  reply(routingId: RoutingId, replyToken: unknown, message: Message | readonly Message[]): void;
}

export interface ZLinkBackendPublisherSocket extends ZLinkBackendSocket {
  lingerMs: number;
  sendTimeoutMs: number;
  sendHighWaterMark: number;
  noDrop: boolean;
  publish(topic: string, message: Message | readonly Message[]): void;
}

export interface ZLinkBackendSubscriberSocket extends ZLinkBackendConnectableSocket {
  setSubscription(topic: string): void;
  subscribe(result: TopicMessage, flags?: ZLinkBackendRecvFlags): boolean;
}

export interface ZLinkBackendReadablePoller {
  wait(timeoutMs: number, refresh?: boolean): boolean;
  waitForReadable(signal?: AbortSignal, wakeOnly?: boolean): Promise<boolean>;
  wake(): void;
  markDrained(): void;
  dispose(): void;
}

export interface ZLinkBackendStreamPacket {
  readonly routingId: RoutingId | null;
  readonly header: Message | null;
  readonly body: Message | null;
  readonly unreliable?: {
    readonly channel: number;
    readonly sequence: number;
    readonly bindingGeneration: number;
  };
  close(): void;
}

export interface ZLinkBackendStreamSocket extends ZLinkBackendSocket {
  readonly sendHighWaterMark: number;
  /** Framework stream ingress uses this bound for packet payload validation. */
  maxMessageSize: number;
  setTlsServer(cert: string, key: string, requireClientCert?: boolean): void;
  configureUdp?(
    key: Uint8Array,
    previousKey: Uint8Array | undefined,
    protocolId: bigint,
    publicAddress: string
  ): void;
  /** False when Core reports the connection has no unreliable queue: a failure, not a fallback. */
  sendUnreliable(
    rid: RoutingId,
    channel: number,
    generation: number,
    headerLength: number,
    body: Uint8Array
  ): boolean;
  recvPacket(packet: ZLinkBackendStreamPacket, flags?: ZLinkBackendRecvFlags): boolean;
  send(
    routingId: RoutingId,
    payload: Message | readonly Message[],
    flags: ZLinkBackendSendFlags
  ): boolean;
  submit(routingId: RoutingId, payload: Message | readonly Message[]): Promise<void>;
  disconnectPeer(routingId: RoutingId): void;
  bindActor(
    sessionRid: RoutingId,
    actor: ZLinkBackendActorRef,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void>;
  unbindActor(
    sessionRid: RoutingId,
    actorId: string,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void>;
  sendBoundActor(
    sessionRid: RoutingId,
    actorId: string,
    parts: readonly Message[],
    flags: ZLinkBackendSendFlags
  ): boolean;
}

export interface ZLinkBackendSocketMonitor extends ZLinkBackendObject {
  onEvent(handler: (event: ZLinkBackendSocketMonitorEvent) => void): void;
  drain(continueReading?: (count: number) => boolean): number;
  dispose(): Promise<void>;
}

export interface ZLinkBackendSpotRouteBridge extends ZLinkBackendObject {
  attachRouterChannel(
    channelName: string,
    router: ZLinkBackendRouterSocket,
    options?: { readonly capabilities?: number }
  ): void;
  send(
    channelName: string,
    targetNodeRid: RoutingId,
    targetSpotId: RoutingId
  ): ZLinkBackendSendOperation;
  request(
    channelName: string,
    targetNodeRid: RoutingId,
    targetSpotId: RoutingId
  ): ZLinkBackendRequestOperation;
  handleRouterReceived(
    channelName: string,
    sourceNodeRid: RoutingId,
    correlation: bigint | number,
    parts: readonly MessageLike[]
  ): boolean;
  dispose(): Promise<void>;
}

export interface ZLinkBackendSpotNode extends ZLinkBackendObject {
  readonly routingId: RoutingId;
  setRoutingId(routingId: RoutingId): void;
  setPublisherRoutingId(routingId: RoutingId): void;
  setSubscriberRoutingId(routingId: RoutingId): void;
  setRouterBind(endpoint: string): void;
  setPubBind(endpoint: string): void;
  connectPeer(endpoint: string): void;
  connectPeerRid(targetNodeRid: RoutingId, endpoint: string): void;
  disconnectPeerRid(targetNodeRid: RoutingId): void;
  disconnectPeer(endpoint: string): void;
  createSpot(): ZLinkBackendSpot;
  getOrCreateSpot(spotId: RoutingId): {
    readonly spot: ZLinkBackendSpot;
    readonly created: boolean;
  };
  status(): ZLinkBackendMeshNodeStatus;
  peers(): readonly ZLinkBackendMeshPeerEntry[];
  subjects(): readonly unknown[];
  createRouteBridge(): ZLinkBackendSpotRouteBridge;
  entrySpot(): ZLinkBackendSpot;
  createActor(actorId: string, request?: Message | readonly Message[]): ZLinkBackendActorRef;
  actorLookup(actorId: string): ZLinkBackendActorRef | undefined;
  destroyActor(actor: ZLinkBackendActorRef, timeoutMs: number, signal?: AbortSignal): Promise<void>;
  replyActorNoBind(
    info: ZLinkBackendActorRecvInfo,
    parts: readonly Message[],
    result: RequestResult
  ): void;
  bindRemoteActorSession(
    actor: ZLinkBackendActorRef,
    sourceNodeRid: RoutingId,
    sourceSessionRid: RoutingId
  ): void;
  closeActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void>;
  dispose(): Promise<void>;
}

export interface ZLinkBackendSpot extends ZLinkBackendObject {
  readonly routingId: RoutingId;
  /** Core lifecycle generation when this object adapts a formal RouteMesh Spot. */
  readonly lifecycleGeneration?: bigint;
  setRoutingId(routingId: RoutingId): void;
  status(): { readonly routingId: RoutingId; readonly lifecycleGeneration: bigint };
  close(): void;
  setSubscription(channelName: string, topic: string): void;
  unsetSubscription(channelName: string, topic: string): void;
  subscribe(result: TopicMessage, flags: ZLinkBackendRecvFlags): boolean;
  recvActorLifecycle(flags: ZLinkBackendRecvFlags): unknown | null;
  drainReply(): number;
  drainChannelReply(subjectHandle: bigint): number;
  setDispatchHandler(handler: (info: ZLinkBackendSpotDispatchInfo) => void): void;
  requestToChannel(
    channelName: string,
    payload: Message | readonly Message[],
    timeoutMs?: number,
    onAdmitted?: () => void,
    requestOperation?: undefined
  ): Promise<readonly Message[]>;
  requestToChannel(
    channelName: string,
    payload: Message | readonly Message[],
    timeoutMs: number | undefined,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
  ): void;
  sendToChannel(channelName: string, payload: Message | readonly Message[]): Promise<void>;
  publish(
    topic: string,
    payload: Message | readonly Message[],
    flags: ZLinkBackendSendFlags
  ): boolean;
  sendToSpot(
    targetRid: RoutingId,
    spotId: RoutingId,
    payload: Message | readonly Message[]
  ): Promise<void>;
  requestToSpot(
    targetRid: RoutingId,
    spotId: RoutingId,
    payload: Message | readonly Message[],
    timeoutMs?: number,
    onAdmitted?: () => void,
    requestOperation?: undefined
  ): Promise<readonly Message[]>;
  requestToSpot(
    targetRid: RoutingId,
    spotId: RoutingId,
    payload: Message | readonly Message[],
    timeoutMs: number | undefined,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
  ): void;
  dispose(): Promise<void>;
}

export interface ZLinkChannelBackendAdapter {
  createContext(): ZLinkBackendContext;
  createTopicMessage(): TopicMessage;
  createDealerSocket(context: ZLinkBackendContext): ZLinkBackendDealerSocket;
  createRouterSocket(context: ZLinkBackendContext): ZLinkBackendRouterSocket;
  createPublisherSocket(context: ZLinkBackendContext): ZLinkBackendPublisherSocket;
  createSubscriberSocket(context: ZLinkBackendContext): ZLinkBackendSubscriberSocket;
  createReadablePoller(socket: ZLinkBackendConnectableSocket): ZLinkBackendReadablePoller;
}

export interface ZLinkMeshBackendAdapter {
  createMeshNode(
    context: ZLinkBackendContext,
    options: {
      readonly meshName: string;
      readonly routingId?: RoutingId;
      readonly entrySpotId?: string;
      readonly sendHighWaterMark?: number;
      readonly receiveHighWaterMark?: number;
      readonly receiveTimeoutMs?: number;
      readonly trustProfile?: string;
      readonly applicationJobQueue: import('../../application-jobs/contracts').ApplicationJobQueuePort;
      readonly applicationJobReceiveFlowFailureSink?: (error: unknown) => void;
      readonly diagnosticLease?: import('../../diagnostics/message-flow-delivery').ZLinkTelemetryLease;
      readonly infrastructureTaskRunner?: import('../../spots/spot-actor-join-dispatch').ZLinkDetachedTaskRunner;
      readonly peerAdmissionSealed?: () => boolean;
      readonly preSubmitAbortSignal?: AbortSignal;
      readonly applicationPreSubmitAbortSignal?: AbortSignal;
    }
  ): ZLinkBackendMeshNode;
}

export interface ZLinkStreamBackendAdapter {
  createStreamSocket(context: ZLinkBackendContext): ZLinkBackendStreamSocket;
  createStreamPacket(): ZLinkBackendStreamPacket;
  createReadablePoller(socket: ZLinkBackendStreamSocket): ZLinkBackendReadablePoller;
}

export interface ZLinkMonitoringBackendAdapter {
  openSocketMonitor(
    socket: ZLinkBackendSocket,
    monitorHwmBytes?: bigint
  ): ZLinkBackendSocketMonitor;
}

export interface ZLinkBackendAdapterFactory {
  createTopicMessage(): TopicMessage;
  createChannelAdapter(): ZLinkChannelBackendAdapter;
  createMeshAdapter(): ZLinkMeshBackendAdapter;
  createStreamAdapter(): ZLinkStreamBackendAdapter;
  createMonitoringAdapter(): ZLinkMonitoringBackendAdapter;
}
