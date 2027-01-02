import type { SessionBindingActivation } from './service-stateful-runtime';
import type { ServiceMetadataWire } from './service-metadata-codec';
import type { PendingOperation } from './operation-registry';
import type { RoutingId } from '../../contracts';
import type { ZLinkBoundSessionSubmissionTurn } from '../streams/bound-session-response-target';
import type { Message } from '../../contracts/Common/Message';
import type { ApplicationJobPermitPort } from '../application-jobs/contracts';
import type {
  ZLinkBackendMessageLike as MessageLike,
  RequestResult,
  SubmitResult
} from '../backend/runtime-values';
import type { ServiceActorRef } from './service-stateful-registry';
import type {
  ServiceDirectSpotRouteFence,
  ServiceRetiredBoundSessionRouteFence
} from './service-stateful-wire-codec';
export enum StreamSessionRuntimeState {
  Created = 1,
  Started = 2,
  Closed = 5
}

export enum MeshNodeRuntimeState {
  Preparing = 1,
  Serving = 2,
  Retiring = 3,
  Draining = 4,
  Stopped = 5,
  Error = 6
}

export enum MeshPeerRuntimeState {
  Connecting = 1,
  Preparing = 2,
  Serving = 3,
  Draining = 4,
  Closed = 5,
  NotRequired = 6
}

export interface MeshOperationId {
  readonly high: bigint;
  readonly low: bigint;
}

export const ReadyDomain = Object.freeze({
  None: 0,
  Application: 1,
  Infrastructure: 2,
  All: 3
} as const);

export const ReadyOwnerKind = Object.freeze({ Node: 1, Spot: 2, Actor: 3 } as const);

export const ReceiveKind = Object.freeze({
  NodeSend: 1,
  NodeRequest: 2,
  ChannelSend: 3,
  ChannelRequest: 4,
  SpotSend: 5,
  SpotRequest: 6,
  SpotMulticast: 7,
  SpotControl: 8,
  ActorSend: 9,
  ActorRequest: 10,
  Completion: 11,
  SendReady: 12,
  TransferControl: 13, // Reserved receive kind.
  InstanceSpotActivation: 14,
  ActorBinding: 15
} as const);

export const OperationKind = Object.freeze({
  NodeRequest: 1,
  ChannelRequest: 2,
  SpotRequest: 3,
  ActorRequest: 4,
  ActorLookup: 5,
  ActorDestroy: 6,
  ActorJoin: 7,
  ActorLeave: 8,
  StreamBind: 9,
  StreamUnbind: 10,
  StreamClose: 11,
  InstanceSpotRequest: 12,
  UserSpotCreate: 13,
  UserSpotClose: 14,
  ActorCreate: 15
} as const);

export function operationRequiresReply(operationKind: number): boolean {
  return (
    operationKind === OperationKind.NodeRequest ||
    operationKind === OperationKind.ChannelRequest ||
    operationKind === OperationKind.SpotRequest ||
    operationKind === OperationKind.ActorRequest ||
    operationKind === OperationKind.InstanceSpotRequest
  );
}

export const ActorLifecycleKind = Object.freeze({
  Created: 1,
  Joined: 2,
  Left: 3,
  Disconnected: 4,
  Destroyed: 5
} as const);

export interface ActorLocation {
  readonly actor: ServiceActorRef;
  readonly spotId: RoutingId | null;
  readonly spotGeneration: bigint;
  readonly membershipEpoch: bigint;
}

export interface ActorControlPayload {
  readonly kind: 'actorControl';
  readonly lifecycleKind: number;
  readonly previousActor: ServiceActorRef | null;
  readonly currentActor: ServiceActorRef | null;
  readonly previousSpotId: RoutingId | null;
  readonly currentSpotId: RoutingId | null;
  readonly previousSpotGeneration: bigint;
  readonly currentSpotGeneration: bigint;
  readonly previousMembershipEpoch: bigint;
  readonly currentMembershipEpoch: bigint;
  readonly resultCode: number;
  /**
   * Command 28 arrived as the canonical service-wire multipart form.  The
   * raw transport owns decoding; the framework uses this retained fence only
   * to run the spec 51 Store-backed type admission before dispatch.
   */
  readonly canonicalActorJoin?: {
    readonly handoffId: string;
    readonly actorNodeRid: string;
    readonly actorGeneration: bigint;
    readonly actorNodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly ownerLeaseGeneration: bigint;
  };
}

export interface ActorJoinCompletionPayload {
  readonly kind: 'actorJoinCompletion';
  readonly joinResult: number;
  readonly actor: ServiceActorRef | null;
  readonly location: ActorLocation;
  /** Target's advertised relocation state chunk cap from the accepted admission reply. 0/undefined = not advertised. */
  readonly receiveChunkLimitBytes?: number;
  /** Exact application payload content type retained for canonical recovery. */
  readonly replyContentType?: string;
  /** Present only when this operation was emitted as canonical command 28. */
  readonly canonicalHandoffId?: string;
}

export interface SendReadyPayload {
  readonly kind: 'sendReady';
  readonly destinationKind: number;
  readonly targetNodeRid: RoutingId | null;
  readonly targetSpotId: RoutingId | null;
  readonly targetActor: ServiceActorRef | null;
  readonly channelName: string | null;
}

/** The Session owner's registry view of one Session binding (Session–Actor binding §5-2). */
export interface ServiceStreamSessionBinding {
  readonly sessionRid: RoutingId;
  readonly actor: ServiceActorRef;
  readonly sessionOwnerNodeRid: RoutingId;
  readonly sessionOwnerNodeGeneration: bigint;
  readonly sessionOwnerId: string;
  readonly sessionOwnerLeaseGeneration: bigint;
  readonly bindingGeneration: bigint;
  readonly membershipEpoch: bigint;
}

export interface ActorBindingControlPayload {
  readonly kind: 'actorBinding';
  readonly transition: 'active' | 'tombstone';
  readonly actor: ServiceActorRef;
  readonly actorNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerLeaseGeneration: bigint;
  readonly bindingGeneration: bigint;
  readonly sessionNodeRid: RoutingId;
  readonly sessionRid: RoutingId;
  readonly sessionOwnerNodeGeneration: bigint;
  readonly sessionOwnerId: string;
  readonly sessionOwnerLeaseGeneration: bigint;
}

export type ReceiveKindData =
  ActorControlPayload | ActorJoinCompletionPayload | SendReadyPayload | ActorBindingControlPayload;

export interface ReadyRecord {
  readonly ownerKind: number;
  readonly domain: number;
  readonly spotId: RoutingId | null;
  readonly actor: ServiceActorRef | null;
  /** True only for a terminal reply/error completion supply. */
  readonly terminalCompletion?: boolean;
  /** Raw ingress already reserved its host permit before the Core receive. */
  readonly ordinaryIngressPreAdmitted?: boolean;
}

export interface ReceiveRequirements {
  readonly messageCount: number;
  readonly partCount: number;
  readonly byteCount: number;
}

export interface ZLinkMessageFollowOrigin {
  readonly deadlineUnixMs?: bigint;
  readonly monotonicDeadlineMs?: number;
  readonly acknowledgeBoundRequest?: () => void;
  readonly requestSource?: import('../locations/request-source-resolver').ZLinkRequestSourceFence;
  readonly sourceNodeRid: RoutingId;
  readonly originalOperation: MeshOperationId;
  readonly originalReplyRouteId: bigint;
  readonly hopCount?: number;
  readonly boundSession?: import('./service-stateful-wire-codec').ServiceBoundSessionSource;
  /** The canonical target accepted with the original native Actor frame. */
  readonly target?: import('./service-stateful-wire-codec').ServiceActorRouteFence;
}

export interface ReceiveRecord {
  readonly commandId?: number;
  readonly serviceIngress?: import('./raw-service-mesh-runtime').RawServiceIngressRecord;
  readonly receivedAt?: Date;
  /** Resolve record prerequisites in owner order, outside an application handler turn. */
  readonly prepareDispatch?: (
    this: ReceiveRecord,
    signal: AbortSignal
  ) => boolean | Promise<boolean>;
  readonly spotTargetAdmission?: import('./service-stateful-runtime').ServiceSpotTargetAdmission;
  readonly publishTurn?: import('./service-stateful-runtime').ServiceSpotPublishTurn;
  /** Location runtime §5. A mailbox admission survives a temporary closure. */
  readonly acceptedObjectWork?: boolean;
  readonly statefulMailboxRecord?: import('./service-mailbox').ServiceMailboxRecord;
  readonly requestSource?: import('../locations/request-source-resolver').ZLinkRequestSourceFence;
  readonly kind: number;
  readonly domain: number;
  readonly sourceNodeRid: RoutingId | null;
  readonly sourceNodeGeneration?: bigint;
  readonly sourceSpotId: RoutingId | null;
  readonly sourceBindingGeneration: bigint;
  readonly sourceActor: ServiceActorRef | null;
  readonly operationId: MeshOperationId;
  readonly operationKind: number;
  readonly channelName: string | null;
  readonly topic: string | null;
  readonly applicationMetadata: ServiceMetadataWire | null;
  readonly packetName?: string;
  readonly contentType?: string;
  readonly kindData: ReceiveKindData | null;
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly failureMessage?: string;
  readonly cause?: unknown;
  readonly parts: Message[];
  /** Returns whether the local operation can still accept a lifecycle reply. */
  readonly isPending?: () => boolean;
  /** Absolute deadline used by the local lifecycle dispatch fence. */
  readonly deadlineUnixMs?: bigint;
  readonly activationRecord?: Extract<
    import('./service-stateful-wire-codec').ServiceStatefulWireRecord,
    { readonly kind: 'instanceSpot' }
  >;
  readonly messageFollowOrigin?: ZLinkMessageFollowOrigin;
  readonly onTerminalCompletion?: () => void | Promise<void>;
  readonly applicationJobPermit?: ApplicationJobPermitPort;
  readonly takeBoundSessionReservation?: () =>
    import('./service-stateful-runtime').ServiceBoundSessionSubmissionReservation | undefined;
  readonly releaseRetainedIngress?: () => void;
  reply(parts: MessageLike | readonly MessageLike[], flags?: number): SubmitResult;
  replyActorJoin(
    joinResult: number,
    parts: MessageLike | readonly MessageLike[],
    flags?: number,
    replyContentType?: string
  ): SubmitResult;
  /** Emits a typed command-20 terminal for a lifecycle request before admission. */
  replyFailure?(
    terminalResult: number,
    failureCode: number,
    tail?: import('./service-stateful-wire-codec').ServiceStatefulReplyTail
  ): SubmitResult;
}

export interface ClaimReceiveResult {
  readonly ok: boolean;
  readonly required?: ReceiveRequirements;
  /** Owned by the receive batch: valid until that batch is reset, received into again, or closed. */
  readonly records: ReceiveRecord[];
}

export interface Claim {
  recvBatch(batch: ReceiveBatch, flags?: number): ClaimReceiveResult;
  release(): void;
}

export interface ReadyBatch {
  readonly records: ReadyRecord[];
  takeClaim(index: number): Claim;
  reset(): void;
  close(): void;
}

export interface ReceiveBatch {
  /** Reuses the batch, limiting this receive to the admitted record count. */
  reset(messageCapacity?: number): void;
  close(): void;
}

export interface MeshNodeStatus {
  readonly state: number;
  readonly routingId: RoutingId;
  readonly meshName: string;
  readonly localEndpoint: string;
  readonly lifecycleGeneration: bigint;
  readonly descriptorRevision: bigint;
  readonly channelCount: number;
  readonly configuredPeerCount: number;
  readonly admittedPeerCount: number;
  readonly drainingPeerCount: number;
  readonly pendingApplicationMessages: bigint;
  readonly pendingInfrastructureMessages: bigint;
  readonly pendingBytes: bigint;
  readonly lastError: number;
  readonly lastChangedMs: bigint;
}

export interface MeshPeerEntry {
  readonly connectionIntentId: bigint;
  readonly source: number;
  readonly state: number;
  readonly routingId: RoutingId | null;
  readonly lifecycleGeneration: bigint;
  readonly descriptorRevision: bigint;
  readonly endpoint: string;
  readonly channelCount: number;
  readonly lastError: number;
  readonly lastChangedMs: bigint;
}

export interface StreamSessionStatus {
  readonly state: number;
  readonly lifecycleGeneration: bigint;
  readonly sessionCount: bigint;
  readonly bindingCount: bigint;
  readonly pendingMessageCount: bigint;
  readonly pendingByteCount: bigint;
  readonly lastError: number;
}

export interface StreamSessionActorAuthorityFence {
  readonly targetNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerLeaseGeneration: bigint;
}

export interface StreamSessionService {
  captureSubmission(
    binding: ServiceStreamSessionBinding
  ):
    | (<T>(submit: () => Promise<T>, turn?: ZLinkBoundSessionSubmissionTurn) => Promise<T>)
    | undefined;
  start(): void;
  shutdown(timeoutMs: number): RequestResult;
  close(): void;
  status(): StreamSessionStatus;
  bindActor(
    sessionRid: RoutingId,
    actor: ServiceActorRef,
    timeoutMs?: number,
    onBindingReplaced?: (
      actorId: string,
      retiredSession: ServiceRetiredBoundSessionRouteFence,
      actor: ServiceActorRef
    ) => void,
    actorAuthority?: StreamSessionActorAuthorityFence,
    close?: () => Promise<void>,
    activation?: SessionBindingActivation
  ): MeshOperationId;
  releaseSessionDelivery(binding: ServiceStreamSessionBinding): void;
  unbindActor(
    sessionRid: RoutingId,
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs?: number,
    onAdmitted?: () => void,
    preSubmitAbortSignal?: AbortSignal
  ): MeshOperationId;
  bindings(sessionRid: RoutingId): ReadonlyArray<ServiceStreamSessionBinding>;
  sendToActor(
    sessionRid: RoutingId,
    actor: ServiceActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number }
  ): Promise<SubmitResult>;
}

export interface MeshPublisher {
  publish(
    channelName: string,
    topic: string,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number; applicationMetadata?: ServiceMetadataWire }
  ): Promise<void>;
  publishAsync(
    channelName: string,
    topic: string,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number; applicationMetadata?: ServiceMetadataWire },
    signal?: AbortSignal
  ): Promise<void>;
  close(): void;
}

export interface ServiceSpot {
  readonly routingId: RoutingId | null;
  status(): { readonly routingId: RoutingId; readonly lifecycleGeneration: bigint };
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
    }
  ): MeshOperationId;
  sendToSpot(
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      routeFence?: ServiceDirectSpotRouteFence;
      entrySpot?: boolean;
    }
  ): Promise<SubmitResult>;
  requestToSpot(
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      flags?: number;
      timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      applicationMetadata?: ServiceMetadataWire;
      routeFence?: ServiceDirectSpotRouteFence;
      onAdmitted?: () => void;
      entrySpot?: boolean;
    },
    completion?: import('../backend/mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId;
  publish(
    channelName: string,
    topic: string,
    parts: MessageLike | readonly MessageLike[],
    options?: { flags?: number; applicationMetadata?: ServiceMetadataWire }
  ): Promise<void>;
  setSubscription(channelName: string, topicFilter: string, kind?: number): void;
  unsetSubscription(channelName: string, topicFilter: string, kind?: number): void;
  close(): void;
}
