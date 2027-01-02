import { randomUUID } from 'node:crypto';
import { toBackendRoutingId } from '../routing-id';
import { parseStrictRfc3339Ms } from '../channels/channel-deadline-parser';
import { materializeRecordPayload, type RecordPayloadWriter } from './record-envelope';
import { COMMANDS } from '../protocol/generated/service_wire_validator.generated';
import { scheduleDeadline } from '../execution/deadline-timer';
import { ZLinkStateLane, startOutsideStateLane } from '../execution/state-lane';
import { requestTerminalError } from '../messaging/request-deadline';
import type { PendingOperation } from './operation-registry';
import type { RequestRuntime } from './request-runtime';
import { inspectRuntime } from '../internal-observation';
import { awaitWithAbort, isAbortError } from '../abort';
import {
  decodeChannelHeader,
  decodeChannelHeaderRecord,
  encodeChannelErrorReplyParts
} from '../channels/channel-envelope';
import { ZLinkBufferMessage } from '../backend/runtime-message';
import { ZLinkStreamMessageKind, decodeStreamHeader } from '../streams/protocol';
import { ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET } from '../actors/actor-packet-relay-wire';
import { createInboundFlow } from '../diagnostics/flow-context';
import {
  dispatchErrorDetails,
  dispatchReasonFromError
} from '../diagnostics/dispatch-error-details';
import {
  decodeRoutingId,
  encodeRoutingIdStorageHex,
  routingIdKey,
  routingIdsEqual
} from '../routing-id';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { AsyncLocalStorage } from 'node:async_hooks';
import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../contracts/Configuration/Registration';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import type { ZLinkAuthoritySnapshot } from '../locations/internal-location-contracts';
import { decodeServiceClosingSpotAuthority } from './service-authority-payload-codec';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { admitServiceRequest, requestDurableService } from './durable-service-request';
import { shouldCompactBackingArray } from '../admission';
import {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError,
  isZLinkBackendResultError
} from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels/dispatch-error-reporter';
import { flowIfEnabled, traceSessionBindingControlDrop } from '../diagnostics/message-flow';
import { captureZLinkExecutionTurn } from '../execution';
import { isTargetOutcomeUnconfirmedError } from '../locations/target-creation-settlement';
import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  internalFrameworkWireReply,
  translateWireReplyDecodeError
} from '../framework-errors-internal';
import { canonicalActorJoinHandoffId, routingIdBytes } from './actor-join-recovery-codec';
import { BoundSessionOrder, operationKey } from './bound-session-order';
import { OperationCancelledError, OperationRegistry } from './operation-registry';
import {
  MessageFollowSuppressionRegistry,
  type MessageFollowSuppressionFence
} from './message-follow-suppression-registry';
import { ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE } from './operation-identity';
import type {
  ZLinkBoundSessionSubmission,
  ZLinkBoundSessionSubmissionTurn
} from '../streams/bound-session-response-target';
import {
  type RawServiceIngressRecord,
  type RawServiceMeshRuntime,
  type ServiceApplicationPayloadInput,
  type RawServicePumpResult
} from './raw-service-mesh-runtime';
import { decodeRouteMeshIngress } from './route-mesh-service-wire';
import type { ApplicationJobRecordLease } from '../application-jobs/application-ingress-record-owner';
import { partsByteLength, type ServiceMailboxRecord } from './service-mailbox';
import { type ServiceMetadataWire } from './service-metadata-codec';
import { serviceApplicationPayload, type ServiceWireValue } from './service-wire-protobuf';
import {
  ActorLifecycleKind,
  OperationKind,
  ReceiveKind,
  type ActorControlPayload,
  type ActorJoinCompletionPayload,
  type ReceiveKindData,
  type ServiceStreamSessionBinding,
  type ZLinkMessageFollowOrigin,
  type StreamSessionActorAuthorityFence
} from './service-runtime-contracts';
import {
  ServiceStaleGenerationError,
  ServiceStatefulRegistry,
  ServiceTerminalOperationRegistry,
  type ServiceActorRef,
  type ServiceActorState,
  type ServiceSessionBinding,
  type ServiceSpotRef,
  type ServiceSpotState
} from './service-stateful-registry';
import {
  M6bServiceWireCommand,
  decodeStatefulHeader,
  decodeStatefulReply,
  encodeActorCreateHeader,
  encodeActorDestroyHeader,
  encodeActorHeader,
  encodeActorJoin,
  encodeBoundSessionBindHeader,
  encodeBoundSessionCloseHeader,
  encodeBoundSessionReplyHeader,
  encodeBoundSessionReplacedHeader,
  encodeBoundSessionSendHeader,
  encodeBoundSessionUnboundHeader,
  encodeInstanceSpotActivationHeader,
  encodeInstanceSpotFollow,
  freezeReadyInstanceSpot,
  freezeSpotPublish,
  type ServiceReadyInstanceRecord,
  type ServiceWireFrozenRecord,
  type ServiceWireOperationId,
  encodeInstanceSpotHeader,
  encodeLogicalMulticastHeader,
  encodeMessageFollowHeader,
  encodeSpotHeader,
  encodeStatefulReply,
  projectMaintenanceReplyRelay,
  encodeUserSpotCloseHeader,
  encodeUserSpotCreateHeader,
  sessionBindingFromWire,
  type ServiceActorCreateRecord,
  type ServiceActorRouteFence,
  type ServiceSessionRelocationSeal,
  type ServiceBoundSessionActorAuthority,
  type ServiceDirectSpotRouteFence,
  type ServiceInstanceActivationTarget,
  type ServiceInstanceColdActivationTarget,
  type ServiceInstanceRouteFence,
  type ServiceInstanceSpotFollowSource,
  type ServiceMessageFollowRoute,
  type ServiceRetiredBoundSessionRouteFence,
  type ServiceSpotRouteFence,
  type ServiceStatefulReplyTail,
  type ServiceStatefulWireRecord,
  type ServiceUserSpotCloseRecord,
  type ServiceUserSpotCreateRecord
} from './service-stateful-wire-codec';
import {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  serviceWireCase,
  ServiceWireFrameworkErrorCode
} from './service-wire-constants';
import { copyPayloadBytes } from '../../contracts/Common/payload-slab';
import {
  ServiceWireProtocolError,
  decodeMultipartParts,
  encodeMultipartPayload,
  type ServiceApplicationPayload
} from './service-wire-m6a-codec';

const USER_SPOT_OPERATION_CAPACITY = 65_536;
const USER_SPOT_OPERATION_REPLAY_RETENTION_MS = 5 * 60_000;

// The queue shares a failed materialization among its participants. Each
// request still needs an error envelope with its own original correlation.
class InstanceMaterializationFailure extends Error {
  constructor(readonly failure: unknown) {
    super('Instance Spot materialization failed.', { cause: failure });
  }
}

function writeTerminalErrorReply(
  owner: { close(): void } | undefined,
  writeReply: () => void
): void {
  owner?.close();
  writeReply();
}

export interface ServiceSpotMessageFollowSeal {
  readonly key: string;
  readonly serial: bigint;
}

type ServiceSpotPublishWire = Extract<ServiceStatefulWireRecord, { kind: 'logicalMulticast' }>;

type ServiceSpotMessageFollowWire =
  | Extract<ServiceStatefulWireRecord, { kind: 'spotSend' | 'spotRequest' }>
  | ServiceSpotPublishWire
  | ServiceReadyInstanceRecord;

interface ServiceSpotMessageFollowRecord {
  readonly ingress: RawServiceIngressRecord;
  readonly wire: ServiceSpotMessageFollowWire;
  readonly localReply?: NonNullable<ServiceStatefulMailboxData['reply']>;
  readonly bytes: number;
}

interface ServiceSpotMessageFollowState {
  readonly seal: ServiceSpotMessageFollowSeal;
  readonly objectKind: 'userSpot' | 'instanceSpot';
  readonly source: ServiceDirectSpotRouteFence;
  readonly queued: Array<ServiceSpotMessageFollowRecord | undefined>;
  queuedHead: number;
  frozenCount: number;
  /** Frozen publishes that no target can run. They end only when the relocation commits. */
  untransferableCount: number;
  queuedCount: number;
  queuedBytes: number;
  target?: ServiceDirectSpotRouteFence & { readonly ownerId?: string };
  suppressionFence?: MessageFollowSuppressionFence;
  expiresAtMs?: number;
  /** Sent to the target and waiting there. Only that forwarding answers it and takes it out. */
  forwarding?: ServiceSpotMessageFollowRecord;
}

/** The one right to run an accepted publish: its handler turn takes it, or a relocation does. */
export interface ServiceSpotPublishTurn {
  readonly pending: boolean;
  take(): boolean;
}

class AcceptedSpotPublish implements ServiceSpotMessageFollowRecord, ServiceSpotPublishTurn {
  constructor(
    private readonly accepted: Set<AcceptedSpotPublish>,
    readonly ingress: RawServiceIngressRecord,
    readonly wire: ServiceSpotPublishWire,
    readonly bytes: number
  ) {
    accepted.add(this);
  }

  get pending(): boolean {
    return this.accepted.has(this);
  }

  take(): boolean {
    return this.accepted.delete(this);
  }
}

export interface ServiceStatefulResult {
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly cause?: unknown;
  readonly failureMessage?: string;
  readonly payload?: ServiceApplicationPayload;
  readonly kindData?: ReceiveKindData;
  readonly applicationMetadata?: ServiceMetadataWire;
  readonly payloadDescriptor?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>;
  /** Carries the authority-owned generation returned by a remote stream bind. */
  readonly streamBinding?: {
    readonly bindingGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
  };
}

export interface ServiceStatefulPendingOperation extends PendingOperation<ServiceStatefulResult> {
  readonly id: bigint;
  readonly promise: Promise<ServiceStatefulResult>;
}

export interface ServiceStatefulMailboxData {
  readonly correlation?: bigint;
  readonly receiveKind: number;
  readonly operationKind: number;
  readonly sourceSpotId?: string;
  readonly sourceActor?: ServiceActorRef;
  readonly sourceBindingGeneration?: bigint;
  readonly channelName?: string;
  readonly topic?: string;
  readonly targetSpot?: ServiceSpotRef;
  readonly targetActor?: ServiceActorRef;
  readonly kindData?: ReceiveKindData;
  readonly applicationMetadata?: ServiceMetadataWire;
  readonly payloadDescriptor?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>;
  readonly messageFollowOrigin?: import('./service-runtime-contracts').ZLinkMessageFollowOrigin;
  readonly spotTargetAdmission?: ServiceSpotTargetAdmission;
  readonly publishTurn?: ServiceSpotPublishTurn;
  /** Prevents a local lifecycle callback from publishing after its operation ended. */
  readonly isPending?: () => boolean;
  /** Carries the local operation deadline into the lifecycle dispatch lane. */
  readonly deadlineUnixMs?: bigint;
  /** Monotonic deadline (performance.now ms) derived from a valid ChannelHeader.deadline on arrival. */
  readonly sourceReadDeadlineMs?: number;
  readonly activationRecord?: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>;
  readonly onTerminalCompletion?: () => void | Promise<void>;
  /** Optional command-28 application payload. */
  readonly canonicalApplicationPayload?: ServiceApplicationPayload;
  readonly reply?: (
    terminalResult: number,
    failureCode: number,
    payload?: ServiceApplicationPayload,
    tail?: ServiceStatefulReplyTail
  ) => boolean;
}

type ServiceActorMessage = Extract<
  ServiceStatefulWireRecord,
  { kind: 'actorSend' | 'actorRequest' }
>;

export type ZLinkActorJoinIngressRouter = (
  origin: import('../application-jobs/contracts').ApplicationJobOrigin,
  message: ZLinkMessageFollowOrigin & { readonly target: ServiceActorRouteFence },
  parts: readonly Buffer[],
  reply: ((parts: readonly Buffer[]) => void) | undefined,
  reject: (error: unknown) => void,
  prepareSource: (signal: AbortSignal) => Promise<void>
) => boolean;

export type ServiceRelocationActorIngressRouter = (
  ...args: [
    ...Parameters<ZLinkActorJoinIngressRouter>,
    onAdmitted?: () => void,
    signal?: AbortSignal
  ]
) => boolean;

export interface ServiceSpotTargetAdmission {
  /** Restored work runs in this order before the messages that arrived for the staged Spot. */
  readonly restoredIndex?: number;
  readonly activation: import('../spots/spot-activation-state').ZLinkSpotActivation;
  readonly confirmed: Promise<boolean>;
  /** Counts one relocated record as a waiting job when it can run. */
  readonly preparePermit?: () => import('../application-jobs/contracts').ApplicationJobPermitPort;
}

/** The node that the transport authenticated as the sender of one record. */
type ServiceIngressSender = Pick<
  RawServiceIngressRecord,
  'sourceRoutingId' | 'sourceNodeGeneration'
>;

export type ServiceRelocationRequest = { readonly sender: ServiceIngressSender } & (
  | { readonly kind: 'actor'; readonly target: ServiceActorRouteFence }
  | { readonly kind: 'spot' | 'instanceSpot'; readonly target: ServiceSpotRouteFence }
);

/** The owner that one relocation replaced here, and the owner fence it gave the object. */
export interface ServiceRelocatedOwner {
  readonly kind: 'actor' | 'spot';
  readonly id: string;
  readonly objectGeneration: bigint;
  readonly source: {
    readonly nodeRid: string;
    readonly nodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
  };
  readonly authorityOwnerGeneration: bigint;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
}

/** Relocation flow §4.4: only the source of the relocation may name the owner before it. */
export function namesRelocationSource(
  source: ServiceRelocatedOwner['source'],
  authorityOwnerGeneration: bigint,
  sender: ServiceIngressSender
): boolean {
  return (
    authorityOwnerGeneration === source.authorityOwnerGeneration &&
    sender.sourceNodeGeneration === source.nodeGeneration &&
    routingIdsEqual(sender.sourceRoutingId, source.nodeRid)
  );
}

/**
 * The committed owner generation of an accepted record. `sourceKeeps` ends the reservation without
 * a reply: the relocation ended before its commit and its source still holds the record.
 */
export type ServiceRelocationConfirmation = bigint | 'stale' | 'sourceKeeps';

type ServiceRelocationSpotAdmission = Pick<ServiceSpotTargetAdmission, 'activation'> & {
  confirm(signal?: AbortSignal): Promise<ServiceRelocationConfirmation>;
};

export type ServiceRelocationRequestAdmission =
  | { readonly kind: 'actor'; readonly route: ServiceRelocationActorIngressRouter }
  | (ServiceRelocationSpotAdmission & { readonly kind: 'spot' })
  | (ServiceRelocationSpotAdmission & {
      readonly kind: 'instanceSpot';
      readonly fromSource: boolean;
      readonly route: ServiceInstanceRouteFence;
      readonly target: ServiceInstanceApplicationTarget;
    });

export type ServiceRelocationRequestAdmissionResolver = (
  request: ServiceRelocationRequest
) => ServiceRelocationRequestAdmission | undefined;

export interface ServiceCanonicalActorJoinCandidate {
  readonly request: ServiceApplicationPayload;
  readonly actorFence: {
    readonly targetNodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly ownerLeaseGeneration: bigint;
  };
  /** Local-only relocation bookkeeping; it is never encoded in command 28. */
  readonly local: { readonly phase: 'admission'; readonly transferId: string };
}

/**
 * Session–Actor binding §4: the owner ID and owner lease generation of a
 * Session owner identity are the host's `(OwnerId, LeaseGeneration)` published
 * in its MeshNode descriptor.
 */
export interface ServiceSessionOwnerToken {
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
  /** Local only: the lease this host held right before, while the current one is valid (§5). */
  readonly previousLeaseGeneration?: bigint;
}

/** The descriptor source of the Session owner identity (§4). */
export interface ServiceSessionOwnerDescriptors {
  /** This host's published token, or undefined while it has no live descriptor. */
  local(): ServiceSessionOwnerToken | undefined;
  /**
   * The token of the admitted peer descriptor with this exact RID and
   * lifecycle generation that passed the Location runtime §4.1 owner lease
   * check, or undefined when no such descriptor exists.
   */
  peer(nodeRid: string, nodeGeneration: bigint): Promise<ServiceSessionOwnerToken | undefined>;
}

/** The four values of one Session owner identity (§4). */
export interface ServiceSessionOwnerIdentity extends ServiceSessionOwnerToken {
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
}

/**
 * The receiving Session owner compares the identity carried by command 42,
 * 51 or 54 with its current values exactly (§4). The Actor owner learns a
 * replaced lease only from its next discovery, so the lease this lifecycle
 * held right before the current one names the same owner too (§5).
 */
export function sessionOwnerFenceMatches(
  local: ServiceSessionOwnerIdentity,
  fence: Pick<
    ServiceRetiredBoundSessionRouteFence,
    | 'sessionOwnerNodeRid'
    | 'sessionOwnerNodeGeneration'
    | 'sessionOwnerId'
    | 'sessionOwnerLeaseGeneration'
  >
): boolean {
  return (
    routingIdsEqual(fence.sessionOwnerNodeRid, local.nodeRid) &&
    fence.sessionOwnerNodeGeneration === local.nodeGeneration &&
    fence.sessionOwnerId === local.ownerId &&
    (fence.sessionOwnerLeaseGeneration === local.leaseGeneration ||
      fence.sessionOwnerLeaseGeneration === local.previousLeaseGeneration)
  );
}

export interface ServiceSessionDelivery {
  readonly egress: ZLinkStateLane;
  readonly pendingTerminalSubmissions: { count: number };
  readonly binding: ServiceSessionBinding;
  /**
   * Delivers the M6A application frame after the binding fence has
   * been validated. The stream adapter owns multipart decoding at that point.
   */
  readonly deliver: (
    sessionRid: string,
    payload: ServiceApplicationPayload,
    channel?: number
  ) => Promise<boolean>;
  readonly close?: () => Promise<void>;
  readonly unbind?: () => Promise<void>;
  /** Enqueues the replacement lifecycle callback on the owning STREAM session. */
  readonly onBindingReplaced?: (
    actorId: string,
    retiredSession: ServiceRetiredBoundSessionRouteFence,
    actor: ServiceActorRef
  ) => void;
}

export interface ServiceBoundSessionSubmissionReservation {
  release(): void;
}

interface ActiveBoundSessionSubmissionReservation {
  count: number;
  releaseEmpty: () => void;
  empty: Promise<void>;
  readonly reservations: Set<ServiceBoundSessionSubmissionReservation>;
}

export interface SessionBindingActivation {
  readonly ready: Promise<boolean>;
  readonly signal: AbortSignal;
  readonly onUnbound?: () => Promise<void>;
}

interface PendingSessionDelivery {
  activationResult?: Promise<ServiceStatefulResult>;
  readonly delivery: ServiceSessionDelivery;
  readonly queue: {
    readonly submit: (current?: ServiceSessionDelivery) => void;
  }[];
  readonly cancel: () => void;
}

interface ServiceInstanceIntent {
  readonly instanceType: string;
  readonly route: ServiceInstanceRouteFence;
}

export interface ServiceInstanceActivationReservation {
  readonly attempt: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly token: string;
}

export type ServiceInstanceApplicationIdentity = Pick<
  ServiceInstanceActivationTarget,
  'targetSpotId' | 'stableType'
>;

export type ServiceInstanceApplicationTarget = ServiceInstanceApplicationIdentity & {
  readonly objectGeneration: bigint;
};

export interface ServiceInstanceApplicationLifecycle {
  isMaterialized(target: ServiceInstanceApplicationIdentity): boolean;
  isMaterializing?(target: ServiceInstanceApplicationIdentity): boolean;
  isIdleEvicting?(target: ServiceInstanceApplicationIdentity): boolean;
  beginIdleEviction?(target: ServiceInstanceApplicationIdentity): boolean;
  materialize(target: ServiceInstanceApplicationIdentity, objectGeneration: bigint): Promise<void>;
  publish?(target: ServiceInstanceApplicationTarget): void;
  discard(target: ServiceInstanceActivationTarget): Promise<void>;
  beginTerminal(target: ServiceInstanceApplicationTarget): void;
  completeTerminal(target: ServiceInstanceApplicationTarget): Promise<boolean>;
}

interface ServiceInstanceActivation {
  readonly spot: Pick<ServiceSpotState, 'ref'>;
  readonly route: ServiceInstanceRouteFence;
}

/** One message that waits for the activation or opening of its Spot. */
interface InstanceActivationParticipant {
  /** A message to a Ready Spot names no type. Its route is checked when it is admitted. */
  readonly stableType?: string;
  readonly admit: (activation: ServiceInstanceActivation) => void;
  /** Starts this message's own work after the previous one failed on a Ready Spot. */
  readonly start?: (
    open: (activation: ServiceInstanceActivation) => void,
    setReady: (ready: boolean) => void,
    isActive: () => boolean,
    onEnded?: (complete: (error: unknown) => void) => void
  ) => Promise<void>;
  /** Admits or re-queues a Ready-Spot message after the previous one failed on a Ready Spot. */
  readonly retry?: () => void;
  /** Ends this participant once when the runtime closes, and releases its job slot. */
  readonly close?: (error: unknown) => void;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
}

interface InstanceSpotQueue {
  readonly participants: Map<string, InstanceActivationParticipant>;
  nextSendId: number;
  ended: boolean;
  end?: (error: unknown) => void;
}

interface InstanceActivationDeadline {
  readonly signal: AbortSignal;
  /** Location runtime §7.1: Ready is submitted only before the deadline, which then cannot win. */
  claimReady(): void;
}

export type ServiceInstanceAuthorityRead =
  | { readonly kind: 'missing' }
  | {
      readonly kind: 'creating';
      readonly objectGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly authority?: ZLinkAuthoritySnapshot;
    }
  | {
      readonly kind: 'ready';
      readonly route: ServiceInstanceRouteFence;
      readonly authority?: ZLinkAuthoritySnapshot;
    };

export type ServiceInstanceAuthorityReserve = {
  readonly kind: 'reserved';
  readonly reservation: ServiceInstanceActivationReservation;
};

/**
 * Synchronous authority port used by the raw ingress turn. An asynchronous
 * provider must complete outside this turn and re-enter with its result.
 */
export interface ServiceInstanceActivationAuthority {
  read(target: ServiceInstanceActivationTarget): ServiceInstanceAuthorityRead;
  reserve(
    target: ServiceInstanceActivationTarget,
    operation: { readonly high: bigint; readonly low: bigint },
    deadlineUnixMs: bigint
  ): ServiceInstanceAuthorityReserve;
  commit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState
  ): { readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence };
  abort(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation
  ): void;
}

/**
 * Promise-based authority port used by real Location Store providers. Raw
 * ingress keeps the first message in memory and resumes activation after each
 * Store operation completes; the binding callback itself never blocks.
 */
export interface ServiceAsyncInstanceActivationAuthority {
  read(
    target: ServiceInstanceActivationTarget,
    instanceIntent?: true,
    acceptsLocal?: (route: ServiceInstanceRouteFence) => boolean,
    firstRequest?: boolean
  ): Promise<ServiceInstanceAuthorityRead>;
  reserve(
    target: ServiceInstanceActivationTarget,
    deadlineUnixMs: bigint,
    firstRequest?: boolean
  ): Promise<ServiceInstanceAuthorityReserve>;
  commit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState
  ): Promise<{ readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence }>;
  abort(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation
  ): Promise<void>;
}

export interface ServiceUserSpotOperationResult {
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly tail?: Extract<
    ServiceStatefulReplyTail,
    { readonly kind: 'userSpotCreate' | 'userSpotClose' | 'actorCreate' }
  >;
  readonly payload?: ServiceApplicationPayload;
}

export interface ServiceUserSpotOperationHandler {
  create(
    record: ServiceUserSpotCreateRecord,
    payload: ServiceApplicationPayload,
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult>;
  close(
    record: ServiceUserSpotCloseRecord,
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult>;
  destroyActor?(fence: ServiceActorRouteFence): void;
  createActor?(
    record: ServiceActorCreateRecord,
    payload: ServiceApplicationPayload,
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult>;
}

const instancePlacementCommand = serviceWireCase(COMMANDS.instance_spot);
const userSpotCreateCommand = serviceWireCase(COMMANDS.user_spot_create);
const replacementAuthorityCommand = serviceWireCase(COMMANDS.bound_session_replaced);
type ExactRetiredBindingCommand = typeof replacementAuthorityCommand;

export function actorRequestBudget(
  deadlineUnixMs?: bigint,
  wallMs = Date.now(),
  monotonicMs = performance.now()
) {
  if (deadlineUnixMs === undefined) return {};
  const remaining = Number(deadlineUnixMs - BigInt(wallMs));
  return remaining > 0
    ? { deadlineUnixMs, monotonicDeadlineMs: monotonicMs + remaining }
    : { deadlineUnixMs };
}

/**
 * Owns M6B routing, identity fences and terminal operations. Application turns
 * remain in the common mailbox, where a claimed Spot or Actor owner is serial.
 */
export class ServiceStatefulRuntime {
  [inspectRuntime]() {
    return Object.freeze({
      canonicalActorJoinHandoffs: this.canonicalActorJoinHandoffs.size,
      spotRoutes: this.spotRoutes.size,
      instanceRoute: (spotId: string) => {
        const route = this.instanceIntents.get(spotId)?.route;
        return route === undefined ? undefined : Object.freeze({ ...route });
      },
      directSpotRoute: (spotId: string) => {
        const route = this.directSpotRoutes.get(directSpotKey(spotId));
        return route === undefined
          ? undefined
          : Object.freeze({ ...route, spot: Object.freeze({ ...route.spot }) });
      },
      spotMessageFollow: Object.freeze(
        [...this.spotMessageFollow.values()].map((state) =>
          Object.freeze({ queuedCount: state.queuedCount, queuedBytes: state.queuedBytes })
        )
      )
    });
  }

  //  Captured at module load, before any application turn exists: running a
  //  callback through this snapshot detaches every AsyncLocalStorage context
  //  (Spot serial turn, execution area, flow) so local loopback ingress
  //  behaves exactly like a frame arriving from the receive pump.
  private static readonly detachedIngressScope = AsyncLocalStorage.snapshot();

  readonly registry: ServiceStatefulRegistry;
  private actorJoinIngressRouter?: ZLinkActorJoinIngressRouter;
  objectIngressOpen?: () => boolean;
  private relocationRequestAdmission?: ServiceRelocationRequestAdmissionResolver;
  private readonly relocatedOwners = new Map<
    string,
    { readonly owner: ServiceRelocatedOwner; readonly expiresAtMs: number }
  >();
  private actorMessageFollowResolver?: (fence: ServiceActorRouteFence) => boolean;

  readonly operations: ServiceTerminalOperationRegistry<
    ServiceStatefulResult,
    ServiceWireOperationId
  >;
  private readonly forwardedBoundRequests = new Set<bigint>();
  readonly sessionOrder = new BoundSessionOrder();
  readonly boundRequests = new Map<
    string,
    {
      readonly id: bigint;
      readonly actor: ServiceActorRef;
      readonly bindingGeneration: bigint;
      readonly sequence: bigint;
      readonly submitted?: ZLinkBoundSessionSubmission;
      readonly receiver?: import('./operation-registry').OperationObserver<unknown, unknown>;
    }
  >();
  private readonly activeBoundSessionReservations = new Map<
    string,
    ActiveBoundSessionSubmissionReservation
  >();
  private readonly pendingSessionDeliveries = new Map<
    string,
    Map<bigint, PendingSessionDelivery>
  >();
  private readonly sessionDeliveries = new Map<string, ServiceSessionDelivery>();
  /**
   * A local Actor owner can replace its own session binding before the
   * replacement notice is looped back through ingress. Retain that exact old
   * delivery until the old session performs its normal close cleanup.
   */
  private readonly retiredSessionDeliveries = new Map<string, ServiceSessionDelivery>();
  private readonly appliedReplacementNotices = new Set<string>();
  private readonly subscriptions = new Map<string, Set<string>>();
  /** Publishes each User Spot accepted and has not started, in accepted order. */
  private readonly acceptedPublishes = new Map<string, Set<AcceptedSpotPublish>>();
  private readonly instanceIntents = new Map<string, ServiceInstanceIntent>();
  private readonly canonicalActorJoinHandoffs = new Map<bigint, string>();
  private readonly actorRoutes = new Map<string, ServiceActorRouteFence>();
  // Direct application messages use the logical Spot ID. Actor joins and
  // lifecycle controls use the exact Spot object generation. Keep both views
  // so changing one routing contract cannot hide the other route fence.
  private readonly spotRoutes = new Map<string, ServiceDirectSpotRouteFence>();
  private readonly directSpotRoutes = new Map<string, ServiceDirectSpotRouteFence>();
  private readonly spotMessageFollow = new Map<string, ServiceSpotMessageFollowState>();
  private readonly spotMessageFollowSuppression = new MessageFollowSuppressionRegistry();
  private nextMessageFollowSerial = 1n;
  private nextMessageFollowOperation = 1n;
  private nextSpotId = 1n;
  private nextSessionSequence = 1n;
  private nextInstanceOperation = 1n;
  private nextObjectOperationCorrelation = 1n;
  private instanceAuthority?: ServiceInstanceActivationAuthority;
  private asyncInstanceAuthority?: ServiceAsyncInstanceActivationAuthority;
  private instanceApplicationLifecycle?: ServiceInstanceApplicationLifecycle;
  private userSpotOperationHandler?: ServiceUserSpotOperationHandler;
  private requestSourceAcceptance?: import('../backend/contracts').ZLinkBackendRequestSourceAcceptance;
  private messageFollowHandler?: (
    record: import('./service-stateful-wire-codec').ServiceMessageFollowRecord
  ) => void;
  private mailboxDropHandler?: (record: {
    readonly kind: 'spot_multicast' | 'actor_control' | 'actor_binding';
    readonly owner: string;
  }) => void;
  private dispatchErrors?: ZLinkDispatchErrorReporter;
  private defaultRequestTimeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS;
  private sessionOwnerDescriptors?: ServiceSessionOwnerDescriptors;
  private dispatchErrorMeshName?: string;
  readonly admittedUserSpotOperations = new Map<
    string,
    {
      readonly request: string;
      readonly replayExpiresAtMs: number;
      readonly result: Promise<ServiceUserSpotOperationResult>;
      settled: boolean;
    }
  >();
  /**
   * Location runtime §7.1: the messages of each Spot that is being activated or whose object is
   * made again, in arrival order and by operation. Their queue opens for all of them in one turn.
   */
  private readonly pendingInstanceActivations = new Map<string, InstanceSpotQueue>();
  private closed = false;
  private readonly creationShutdown = new AbortController();

  constructor(
    private readonly raw: RawServiceMeshRuntime,
    readonly nodeRid: string,
    readonly nodeGeneration: bigint,
    onPendingOperationsChanged?: () => void,
    private readonly requests?: RequestRuntime,
    entrySpotId?: string
  ) {
    this.operations = new ServiceTerminalOperationRegistry(
      requests?.operations<ServiceStatefulResult, ServiceWireOperationId>() ??
        new OperationRegistry(undefined, onPendingOperationsChanged, (reason) =>
          requestTerminalError('Request', reason)
        ),
      requests === undefined ? undefined : () => {}
    );
    this.registry = new ServiceStatefulRegistry(nodeRid, nodeGeneration, entrySpotId);
    this.registry.createEntrySpot();
    raw.setServiceIngress((record) => this.ingress(record), acceptsStatefulIngress);
  }

  setMailboxDropHandler(
    handler: (record: {
      readonly kind: 'spot_multicast' | 'actor_control' | 'actor_binding';
      readonly owner: string;
    }) => void
  ): void {
    this.mailboxDropHandler = handler;
  }

  setSessionOwnerDescriptors(source: ServiceSessionOwnerDescriptors): void {
    this.sessionOwnerDescriptors = source;
  }

  refreshSessionOwnerLeases(
    ...args: Parameters<ServiceStatefulRegistry['refreshSessionOwnerLeases']>
  ): void {
    this.registry.refreshSessionOwnerLeases(...args);
  }

  /** §4: this host's Session owner identity, taken from its own descriptor. */
  private localSessionOwner(): ServiceSessionOwnerIdentity | undefined {
    const token = this.sessionOwnerDescriptors?.local();
    return token === undefined
      ? undefined
      : { nodeRid: this.nodeRid, nodeGeneration: this.nodeGeneration, ...token };
  }

  /**
   * §4: the identity of the Session owner that requested a bind. It is this
   * host's own descriptor, or the admitted peer descriptor of that exact
   * lifecycle that passed the owner lease check. Without one the bind is
   * rejected instead of storing a guessed identity.
   */
  private async sessionOwnerOf(
    nodeRid: string,
    nodeGeneration: bigint
  ): Promise<ServiceSessionOwnerIdentity> {
    const token = routingIdsEqual(nodeRid, this.nodeRid)
      ? nodeGeneration === this.nodeGeneration
        ? this.sessionOwnerDescriptors?.local()
        : undefined
      : await this.sessionOwnerDescriptors?.peer(nodeRid, nodeGeneration);
    if (token === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Session owner '${nodeRid}' has no live MeshNode descriptor for its lifecycle.`
      );
    }
    return {
      nodeRid,
      nodeGeneration,
      ownerId: token.ownerId,
      leaseGeneration: token.leaseGeneration
    };
  }

  setDispatchErrorReporter(reporter: ZLinkDispatchErrorReporter, meshName: string): void {
    this.dispatchErrors = reporter;
    this.dispatchErrorMeshName = meshName;
  }

  setDefaultRequestTimeoutMs(timeoutMs: number): void {
    this.defaultRequestTimeoutMs = timeoutMs;
  }

  createSpot(
    routingId?: string,
    kind: 'user' | 'instance' = 'user',
    stableType = kind
  ): ServiceSpotState {
    this.requireOpen();
    return this.registry.createSpot(routingId ?? this.automaticSpotId(), kind, stableType);
  }

  private automaticSpotId(): string {
    const sequence = this.nextSpotId++;
    const id =
      typeof this.nodeRid === 'string'
        ? `spot-${this.nodeRid}-${sequence}`
        : `spot-rid:${encodeRoutingIdStorageHex(this.nodeRid)}:${sequence}`;
    return Buffer.byteLength(id) <= 255 ? id : randomUUID();
  }

  restoreUserSpotAuthority(
    spotId: string,
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint
  ): ServiceSpotState {
    this.requireOpen();
    return this.registry.restoreSpot(
      { spotId, generation },
      'user',
      stableType,
      authorityOwnerGeneration
    );
  }

  restoreSpotAuthority(
    spotId: string,
    objectKind: 'user_spot' | 'instance_spot',
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint
  ): ServiceSpotState {
    this.requireOpen();
    return this.registry.restoreSpot(
      { spotId, generation },
      objectKind === 'user_spot' ? 'user' : 'instance',
      stableType,
      authorityOwnerGeneration
    );
  }

  entrySpot(): ServiceSpotState {
    return this.registry.createEntrySpot();
  }

  createActor(actorId: string, stableType = 'actor'): ServiceActorState {
    this.requireOpen();
    return this.registry.createActor(actorId, stableType);
  }

  restoreActorAuthority(
    actorId: string,
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint,
    spotId: string,
    spotGeneration: bigint,
    membershipEpoch: bigint
  ): ServiceActorState {
    this.requireOpen();
    return this.registry.restoreActor(
      { nodeRid: this.nodeRid, actorId, generation },
      stableType,
      { spotId, generation: spotGeneration },
      membershipEpoch,
      authorityOwnerGeneration
    );
  }

  discardRelocatedActor(actor: ServiceActorRef): void {
    this.requireOpen();
    this.registry.destroyActor(actor);
  }

  actorSessionBinding(
    actor: Pick<ServiceActorRef, 'actorId' | 'generation'>
  ): ServiceSessionBinding | undefined {
    return this.registry.binding(actor);
  }

  retireActorSessionBinding(binding: ServiceSessionBinding): void {
    const current = this.registry.binding(binding.actor);
    if (current !== undefined && sameSessionBinding(current, binding)) {
      this.registry.unbindSession(
        binding.actor,
        binding.bindingGeneration,
        binding.sessionRid,
        binding.sessionOwnerNodeRid
      );
    }
  }

  restoreActorSessionBinding(
    actorRef: ServiceActorRef,
    sessionNodeRid: string,
    sessionRid: string,
    bindingGeneration: bigint,
    sessionOwner?: Pick<
      ServiceSessionBinding,
      'sessionOwnerNodeGeneration' | 'sessionOwnerId' | 'sessionOwnerLeaseGeneration'
    >
  ): void {
    this.requireOpen();
    const actor = this.registry.actor(actorRef.actorId);
    if (
      actor === undefined ||
      actor.ref.generation !== actorRef.generation ||
      !routingIdsEqual(actor.ref.nodeRid, actorRef.nodeRid)
    ) {
      throw new ServiceStaleGenerationError('actor', actorRef.actorId);
    }
    const current = this.registry.binding(actor.ref);
    if (
      current?.bindingGeneration === bindingGeneration &&
      routingIdsEqual(current.sessionOwnerNodeRid, sessionNodeRid) &&
      routingIdsEqual(current.sessionRid, sessionRid)
    ) {
      return;
    }
    this.registry.installSessionBinding({
      actor: actor.ref,
      sessionRid,
      sessionOwnerNodeRid: sessionNodeRid,
      bindingGeneration,
      sessionOwnerNodeGeneration: sessionOwner?.sessionOwnerNodeGeneration,
      sessionOwnerId: sessionOwner?.sessionOwnerId,
      sessionOwnerLeaseGeneration: sessionOwner?.sessionOwnerLeaseGeneration,
      membershipEpoch: actor.membershipEpoch
    });
  }

  activateInstanceSpot(
    spotId: string,
    instanceType: string,
    attempt: bigint,
    authorityOwnerGeneration = attempt
  ): { readonly spot: ServiceSpotState; readonly created: boolean } {
    this.requireOpen();
    const current = this.registry.spot(spotId);
    if (current !== undefined) {
      if (current.kind !== 'instance' || current.stableType !== instanceType) {
        throw new TypeError(`Instance Spot '${spotId}' is assigned to another type.`);
      }
      if (current.ref.generation > attempt) {
        throw new ServiceStaleGenerationError('spot', spotId);
      }
      if (current.ref.generation === attempt) {
        return {
          spot:
            current.authorityOwnerGeneration === authorityOwnerGeneration
              ? current
              : this.registry.restoreSpot(
                  current.ref,
                  'instance',
                  instanceType,
                  authorityOwnerGeneration
                ),
          created: false
        };
      }
      if (!this.registry.closeSpot(current.ref)) {
        throw new ServiceStaleGenerationError('spot', spotId);
      }
    }
    return {
      spot: this.registry.restoreSpot(
        { spotId, generation: attempt },
        'instance',
        instanceType,
        authorityOwnerGeneration
      ),
      created: true
    };
  }

  registerInstanceIntent(instanceType: string, route: ServiceInstanceRouteFence): void {
    if (
      !routingIdsEqual(route.targetNodeRid, this.nodeRid) ||
      route.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', route.targetSpotId);
    }
    const current = this.instanceIntents.get(route.targetSpotId);
    if (current !== undefined) {
      if (current.instanceType === instanceType && sameInstanceRoute(current.route, route)) {
        return;
      }
      if (current.route.objectGeneration < route.objectGeneration) {
        this.instanceIntents.set(
          route.targetSpotId,
          Object.freeze({ instanceType, route: { ...route } })
        );
        return;
      }
      if (current.route.objectGeneration > route.objectGeneration) {
        return;
      }
      if (current.route.authorityOwnerGeneration > route.authorityOwnerGeneration) {
        return;
      }
      if (current.route.authorityOwnerGeneration === route.authorityOwnerGeneration) {
        if (!sameInstanceOwnerLifecycle(current.route, route)) {
          throw new ServiceStaleGenerationError('spot', route.targetSpotId);
        }
        // The same rule as rememberSpotRoute: a token replacement raises the lease.
        if (current.route.leaseGeneration > route.leaseGeneration) return;
        if (current.route.storeVersion === route.storeVersion) {
          throw new ServiceStaleGenerationError('spot', route.targetSpotId);
        }
      }
    }
    this.instanceIntents.set(
      route.targetSpotId,
      Object.freeze({ instanceType, route: { ...route } })
    );
  }

  instanceSpotApplicationTarget(
    spotId: string
  ): { readonly stableType: string; readonly objectGeneration: bigint } | undefined {
    const intent = this.instanceIntents.get(spotId);
    const spot = this.registry.spot(spotId);
    if (
      intent === undefined ||
      spot?.kind !== 'instance' ||
      spot.state !== 'ready' ||
      spot.ref.generation !== intent.route.objectGeneration
    ) {
      return undefined;
    }
    return {
      stableType: intent.instanceType,
      objectGeneration: intent.route.objectGeneration
    };
  }

  forgetInstanceIntent(
    spotId: string,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    storeVersion?: string
  ): void {
    const current = this.instanceIntents.get(spotId);
    if (
      current?.route.objectGeneration === objectGeneration &&
      current.route.authorityOwnerGeneration === authorityOwnerGeneration &&
      (storeVersion === undefined || current.route.storeVersion === storeVersion)
    ) {
      this.instanceIntents.delete(spotId);
    }
  }

  completeClosedInstance(spotId: string, objectGeneration: bigint): void {
    const current = this.instanceIntents.get(spotId);
    if (current !== undefined && current.route.objectGeneration === objectGeneration) {
      this.forgetClosedInstanceRoute(current.route);
    }
  }

  registerInstanceActivationAuthority(authority: ServiceInstanceActivationAuthority): void {
    this.requireOpen();
    if (
      this.asyncInstanceAuthority !== undefined ||
      (this.instanceAuthority !== undefined && this.instanceAuthority !== authority)
    ) {
      throw new Error('Instance activation authority is already registered.');
    }
    this.instanceAuthority = authority;
  }

  registerAsyncInstanceActivationAuthority(
    authority: ServiceAsyncInstanceActivationAuthority
  ): void {
    this.requireOpen();
    if (
      this.instanceAuthority !== undefined ||
      (this.asyncInstanceAuthority !== undefined && this.asyncInstanceAuthority !== authority)
    ) {
      throw new Error('Instance activation authority is already registered.');
    }
    this.asyncInstanceAuthority = authority;
  }

  registerInstanceApplicationLifecycle(lifecycle: ServiceInstanceApplicationLifecycle): void {
    if (this.instanceApplicationLifecycle !== undefined) {
      throw new Error('Instance application lifecycle is already registered.');
    }
    this.instanceApplicationLifecycle = lifecycle;
  }

  registerUserSpotOperationHandler(handler: ServiceUserSpotOperationHandler): void {
    this.requireOpen();
    if (this.userSpotOperationHandler !== undefined && this.userSpotOperationHandler !== handler) {
      throw new Error('User Spot operation handler is already registered.');
    }
    this.userSpotOperationHandler = handler;
  }

  requestUserSpotCreate(
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCreateRecord, 'kind' | 'correlation' | 'operation'> & {
      readonly operation?: ServiceWireOperationId;
    },
    payload: ServiceApplicationPayload,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    if (payload.payload.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
      throw new RangeError('Creation request exceeds the Location Store value limit.');
    }
    const correlation = this.nextObjectOperationCorrelation++;
    const operation = request.operation ?? {
      high: this.nodeGeneration,
      low: correlation
    };
    return this.requestUserSpotOperation(
      targetNodeRid,
      [
        encodeUserSpotCreateHeader({
          ...request,
          sourceNodeRid: this.nodeRid,
          sourceNodeGeneration: this.nodeGeneration,
          correlation,
          operation,
          payloadDescriptor: {
            packetName: payload.packetName,
            contentType: payload.contentType
          }
        }),
        payloadView(payload.payload)
      ],
      correlation,
      'userSpotCreate',
      timeoutMs,
      request.targetNodeGeneration
    );
  }

  requestUserSpotClose(
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCloseRecord, 'kind' | 'correlation' | 'operation'>,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    const correlation = this.nextObjectOperationCorrelation++;
    const operation = {
      high: this.nodeGeneration,
      low: correlation
    };
    return this.requestUserSpotOperation(
      targetNodeRid,
      [
        encodeUserSpotCloseHeader({
          ...request,
          sourceNodeRid: this.nodeRid,
          sourceNodeGeneration: this.nodeGeneration,
          correlation,
          operation
        })
      ],
      correlation,
      'userSpotClose',
      timeoutMs,
      request.target.targetNodeGeneration
    );
  }

  requestActorCreate(
    targetNodeRid: string,
    request: Omit<ServiceActorCreateRecord, 'kind' | 'correlation'>,
    payload: ServiceApplicationPayload,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    if (payload.payload.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
      throw new RangeError('Creation request exceeds the Location Store value limit.');
    }
    const correlation = this.nextObjectOperationCorrelation++;
    return this.requestUserSpotOperation(
      targetNodeRid,
      [
        encodeActorCreateHeader({
          ...request,
          sourceNodeRid: this.nodeRid,
          sourceNodeGeneration: this.nodeGeneration,
          correlation,
          operation: request.operation,
          payloadDescriptor: {
            packetName: payload.packetName,
            contentType: payload.contentType
          }
        }),
        payloadView(payload.payload)
      ],
      correlation,
      'actorCreate',
      timeoutMs,
      request.targetNodeGeneration
    );
  }

  rememberActorRoute(route: ServiceActorRouteFence): void {
    if (route.actor.nodeRid.length === 0) {
      throw new TypeError('Actor route requires a target node.');
    }
    this.actorRoutes.set(
      actorKey(route.actor),
      Object.freeze({
        actor: Object.freeze({ ...route.actor }),
        targetNodeGeneration: route.targetNodeGeneration,
        authorityOwnerGeneration: route.authorityOwnerGeneration,
        ownerLeaseGeneration: route.ownerLeaseGeneration
      })
    );
  }

  rememberSpotRoute(route: ServiceDirectSpotRouteFence): void {
    // Direct application messages address the logical Spot ID. Keep one
    // current owner route per ID so a same-owner reactivation can replace the
    // old object generation without making the next application message
    // stale. Message Follow and lifecycle controls keep using spotKey().
    const key = directSpotKey(route.spot.spotId);
    const current = this.directSpotRoutes.get(key);
    if (current !== undefined && sameDirectSpotRoute(current, route)) {
      this.spotRoutes.set(spotKey(route.spot), current);
      return;
    }
    if (current !== undefined) {
      if (current.spot.generation < route.spot.generation) {
        const next = freezeDirectSpotRoute(route);
        this.directSpotRoutes.set(key, next);
        this.spotRoutes.set(spotKey(route.spot), next);
        return;
      }
      if (current.spot.generation > route.spot.generation) {
        return;
      }
      if (current.authorityOwnerGeneration > route.authorityOwnerGeneration) {
        return;
      }
      if (current.authorityOwnerGeneration === route.authorityOwnerGeneration) {
        // One owner generation belongs to one node lifecycle. StoreVersion is the
        // mutable CAS fence, and a token replacement (location runtime §5.1) raises
        // only the lease: the route follows both, and never returns to an older lease.
        if (
          !routingIdsEqual(current.targetNodeRid, route.targetNodeRid) ||
          current.targetNodeGeneration !== route.targetNodeGeneration
        )
          throw new ServiceStaleGenerationError('spot', route.spot.spotId);
        if (current.ownerLeaseGeneration > route.ownerLeaseGeneration) return;
      }
    }
    const next = freezeDirectSpotRoute(route);
    this.directSpotRoutes.set(key, next);
    this.spotRoutes.set(spotKey(route.spot), next);
  }

  async sendMessageFollowNotification(
    targetNodeRid: string,
    record: Omit<import('./service-stateful-wire-codec').ServiceMessageFollowRecord, 'kind'>
  ): Promise<boolean> {
    this.requireOpen();
    return await this.raw.sendService(targetNodeRid, [encodeMessageFollowHeader(record)]);
  }

  setMessageFollowHandler(
    handler: (record: import('./service-stateful-wire-codec').ServiceMessageFollowRecord) => void
  ): void {
    this.messageFollowHandler = handler;
  }

  setRequestSourceAcceptance(
    acceptance: import('../backend/contracts').ZLinkBackendRequestSourceAcceptance
  ): void {
    this.requestSourceAcceptance = acceptance;
  }

  /**
   * Location runtime §9.3: the first accepting owner reads the sender's owner values once. A
   * sender without a live descriptor ends the request Unavailable (Session·Actor binding §4). The
   * polled descriptors answer without a promise; only a Store read returns one.
   */
  private acceptRequestSource(
    ingress: RawServiceIngressRecord,
    signal?: AbortSignal,
    reportRequestFailure = true
  ): Promise<void> | undefined {
    if (ingress.requestSource !== undefined) return undefined;
    const acceptance = this.requestSourceAcceptance;
    if (acceptance === undefined) return undefined;
    const generation = this.ingressSourceGeneration(ingress);
    const sourceRouteHex =
      ingress.sourceRoute === undefined || ingress.sourceRoute.length === 0
        ? undefined
        : Buffer.from(ingress.sourceRoute).toString('hex');
    const sourceRid =
      sourceRouteHex === undefined
        ? ingress.sourceRoutingId
        : decodeRoutingId(ingress.sourceRoutingId, sourceRouteHex);
    const wire = Object.getOwnPropertyDescriptor(ingress, 'wire')?.value as
      RawServiceIngressRecord['wire'] | undefined;
    const actorBody =
      wire?.command === 'actorRequest' || wire?.command === 'actorSend'
        ? (wire[wire.command] as
            { boundSessionTail?: unknown; messageFollowHopCount?: number } | undefined)
        : undefined;
    const record =
      actorBody?.boundSessionTail !== undefined && actorBody.messageFollowHopCount === 0
        ? decodeStatefulHeader(wire!)
        : undefined;
    const actorRecord =
      record?.kind === 'actorRequest' || record?.kind === 'actorSend' ? record : undefined;
    const boundSession = actorRecord?.boundSession;
    const session =
      boundSession !== undefined ? this.registry.binding(actorRecord!.target.actor) : undefined;
    if (
      boundSession !== undefined &&
      session?.sessionOwnerId !== undefined &&
      session.sessionOwnerLeaseGeneration !== undefined &&
      session.sessionOwnerNodeGeneration !== undefined &&
      routingIdsEqual(sourceRid, session.sessionOwnerNodeRid) &&
      generation === session.sessionOwnerNodeGeneration &&
      boundSession.bindingGeneration === session.bindingGeneration &&
      routingIdsEqual(boundSession.sessionRid, session.sessionRid)
    ) {
      this.recordRequestSource(ingress, {
        ownerId: session.sessionOwnerId,
        leaseGeneration: session.sessionOwnerLeaseGeneration,
        nodeRid: session.sessionOwnerNodeRid as RawServiceIngressRecord['sourceRoutingId'],
        nodeGeneration: session.sessionOwnerNodeGeneration
      });
      return undefined;
    }
    const source = acceptance(
      sourceRid,
      generation,
      sourceRouteHex ?? encodeRoutingIdStorageHex(sourceRid),
      signal
    );
    if (source instanceof Promise) {
      return source.then(
        (read) => this.recordRequestSource(ingress, read),
        (error: unknown) => {
          if (
            reportRequestFailure &&
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable &&
            this.dispatchErrors?.captureEnabled() === true
          ) {
            this.dispatchErrors.report({
              surface: ZLinkDispatchErrorSurface.Node,
              messageKind: ZLinkDispatchMessageKind.Request,
              reason: ZLinkDispatchErrorReason.StaleTarget,
              action: ZLinkDispatchErrorAction.ReplyError,
              meshName: this.dispatchErrorMeshName,
              sourceRid: ingress.sourceRoutingId,
              error
            });
          }
          throw error;
        }
      );
    }
    this.recordRequestSource(ingress, source);
    return undefined;
  }

  private recordRequestSource(
    ingress: RawServiceIngressRecord,
    source: import('../locations/request-source-resolver').ZLinkRequestSourceFence | undefined
  ): void {
    if (source === undefined) throw requestSourceUnavailable(ingress.sourceRoutingId);
    ingress.requestSource = source;
  }

  sealSpotMessageFollowIngress(
    source: ServiceDirectSpotRouteFence
  ): ServiceSpotMessageFollowSeal | undefined {
    this.requireOpen();
    if (
      !routingIdsEqual(source.targetNodeRid, this.nodeRid) ||
      source.targetNodeGeneration !== this.nodeGeneration
    ) {
      return undefined;
    }
    const key = spotKey(source.spot);
    if (this.spotMessageFollow.has(key)) return undefined;
    const sourceSpot = this.registry.requireSpot(source.spot);
    const seal = Object.freeze({ key, serial: this.nextMessageFollowSerial++ });
    const state: ServiceSpotMessageFollowState = {
      seal,
      objectKind: sourceSpot.kind === 'user' ? 'userSpot' : 'instanceSpot',
      source: freezeDirectSpotRoute(source),
      queued: [],
      queuedHead: 0,
      frozenCount: 0,
      untransferableCount: 0,
      queuedCount: 0,
      queuedBytes: 0
    };
    this.spotMessageFollow.set(key, state);
    // The turns still waiting in the Spot queue end without running these publishes.
    for (const publish of this.acceptedPublishes.get(source.spot.spotId) ?? []) {
      publish.take();
      holdSpotMessage(state, publish);
    }
    return seal;
  }

  async freezeSpotRelocationIngress(
    seal: ServiceSpotMessageFollowSeal
  ): Promise<readonly ServiceWireFrozenRecord[]> {
    const state = this.exactSpotMessageFollow(seal);
    if (state === undefined || state.target !== undefined) {
      throw new Error('Spot relocation ingress seal is stale.');
    }
    const end = state.queued.length;
    const records: ServiceWireFrozenRecord[] = [];
    let untransferable = 0;
    // Snapshot the range before resolving requester authority. Ingress admitted
    // during that lookup belongs to the following range, in arrival order.
    for (let index = state.frozenCount; index < end; index++) {
      const { ingress, wire } = state.queued[index]!;
      if (wire.kind === 'logicalMulticast') {
        const publish = await this.freezePublish(ingress, wire);
        if (publish === undefined) untransferable += 1;
        else records.push(publish);
        continue;
      }
      if (wire.kind !== 'instanceSpot') continue;
      const pendingSource = this.acceptRequestSource(ingress);
      if (pendingSource !== undefined) await pendingSource;
      const source = ingress.requestSource;
      if (source === undefined) throw requestSourceUnavailable(ingress.sourceRoutingId);
      records.push(
        freezeReadyInstanceSpot(
          source,
          wire,
          serviceApplicationPayload(statefulIngressBody(ingress), ingress.parts[1]!),
          statefulIngressMetadata(ingress)
        )
      );
    }
    state.frozenCount = end;
    state.untransferableCount += untransferable;
    return records;
  }

  /** Undefined when no target could run the publish, so it must not stop the relocation. */
  private async freezePublish(
    ingress: RawServiceIngressRecord,
    wire: ServiceSpotPublishWire
  ): Promise<ServiceWireFrozenRecord | undefined> {
    const payload = serviceApplicationPayload(statefulIngressBody(ingress), ingress.parts[1]!);
    try {
      decodeMultipartParts(payload.payload, (part) => part);
      await this.acceptRequestSource(ingress);
    } catch {
      return undefined;
    }
    const source = ingress.requestSource;
    return source === undefined
      ? undefined
      : freezeSpotPublish(source, wire, payload, statefulIngressMetadata(ingress));
  }

  abortSpotMessageFollowIngress(seal: ServiceSpotMessageFollowSeal): boolean {
    const state = this.exactSpotMessageFollow(seal);
    if (state === undefined || state.target !== undefined) return false;
    this.removeSpotMessageFollow(state);
    try {
      while (state.queuedCount > 0) {
        const record = this.peekSpotMessageFollow(state)!;
        const result = this.restoreSpotMessageFollowRecord(state, record);
        if (result !== 'application') {
          throw new Error('Aborted Spot ingress could not be restored to its source queue.');
        }
        this.takeSpotMessageFollow(state);
      }
      return true;
    } catch (error) {
      while (state.queuedCount > 0) this.takeSpotMessageFollow(state);
      throw error;
    }
  }

  async commitSpotMessageFollowIngress(
    seal: ServiceSpotMessageFollowSeal,
    target: (ServiceDirectSpotRouteFence & { readonly ownerId?: string }) | null,
    durationMs: number
  ): Promise<boolean> {
    const state = this.exactSpotMessageFollow(seal);
    if (state === undefined || state.target !== undefined) return false;
    if (target !== null && (!Number.isSafeInteger(durationMs) || durationMs < 0)) {
      throw new RangeError('Message Follow duration must be a non-negative safe integer.');
    }
    if (
      target !== null &&
      (target.spot.spotId !== state.source.spot.spotId ||
        target.spot.generation !== state.source.spot.generation ||
        target.authorityOwnerGeneration <= state.source.authorityOwnerGeneration ||
        routingIdsEqual(target.targetNodeRid, this.nodeRid))
    ) {
      throw new ServiceStaleGenerationError('spot', state.source.spot.spotId);
    }
    for (let index = 0; index < state.untransferableCount; index++)
      this.mailboxDropHandler?.({ kind: 'spot_multicast', owner: state.source.spot.spotId });
    this.forgetSpotRoute(state.source.spot, state.source.authorityOwnerGeneration);
    if (state.objectKind === 'instanceSpot') {
      this.forgetInstanceIntent(
        state.source.spot.spotId,
        state.source.spot.generation,
        state.source.authorityOwnerGeneration
      );
    }
    if (target === null) {
      // A target can hold a copy of this work, so the requester must not resubmit it.
      this.failExpiredSpotMessageFollow(
        state,
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          `Spot '${state.source.spot.spotId}' relocation ended without a Message Follow route.`
        )
      );
      return true;
    }
    for (let index = 0; index < state.frozenCount; index++) {
      if (state.queued[index]?.wire.kind === 'instanceSpot') {
        this.releaseSpotMessageFollowRecord(state, index);
      }
    }
    state.target = { ...freezeDirectSpotRoute(target), ownerId: target.ownerId };
    state.suppressionFence = spotMessageFollowSuppressionFence(
      state.objectKind,
      state.source,
      state.target
    );
    this.spotMessageFollowSuppression.retainRoute(state.suppressionFence);
    state.expiresAtMs = durationMs === 0 ? Number.MAX_SAFE_INTEGER : performance.now() + durationMs;
    await this.drainSpotMessageFollow(state);
    if (durationMs === 0) {
      // Messages that arrived while this commit ended have no route.
      this.failExpiredSpotMessageFollow(
        state,
        new ServiceStaleGenerationError('spot', state.source.spot.spotId)
      );
    }
    return true;
  }

  forgetSpotRoute(
    spot: ServiceSpotRef,
    authorityOwnerGeneration: bigint,
    storeVersion?: string
  ): void {
    const exactKey = spotKey(spot);
    const exact = this.spotRoutes.get(exactKey);
    const current = this.directSpotRoutes.get(directSpotKey(spot.spotId));
    if (
      exact?.authorityOwnerGeneration === authorityOwnerGeneration &&
      (storeVersion === undefined || exact.storeVersion === storeVersion)
    ) {
      this.spotRoutes.delete(exactKey);
    }
    const key = directSpotKey(spot.spotId);
    if (
      current?.authorityOwnerGeneration === authorityOwnerGeneration &&
      current.spot.generation === spot.generation &&
      (storeVersion === undefined || current.storeVersion === storeVersion)
    ) {
      this.directSpotRoutes.delete(key);
    }
  }

  actor(actorId: string): ServiceActorState | undefined {
    return this.registry.actor(actorId);
  }

  setSubscription(spot: ServiceSpotState, channelName: string, topicFilter: string): void {
    this.registry.requireSpot(spot.ref);
    if (spot.kind === 'instance') {
      throw new Error('Instance Spots do not support logical multicast subscriptions.');
    }
    const key = subscriptionKey(channelName, topicFilter);
    const subscriptions = this.subscriptions.get(spot.ref.spotId) ?? new Set<string>();
    subscriptions.add(key);
    this.subscriptions.set(spot.ref.spotId, subscriptions);
  }

  unsetSubscription(spot: ServiceSpotState, channelName: string, topicFilter: string): void {
    const subscriptions = this.subscriptions.get(spot.ref.spotId);
    if (subscriptions === undefined) return;
    subscriptions.delete(subscriptionKey(channelName, topicFilter));
    if (subscriptions.size === 0) this.subscriptions.delete(spot.ref.spotId);
  }

  clearSubscriptions(spotId: string): void {
    this.subscriptions.delete(spotId);
    this.acceptedPublishes.delete(spotId);
  }

  async publishLogicalMulticast(
    channelName: string,
    topic: string,
    payload: ServiceApplicationPayload,
    sourceSpotId = this.nodeRid,
    metadataFrame?: ServiceMetadataWire
  ): Promise<void> {
    const header = encodeLogicalMulticastHeader(
      channelName,
      topic,
      sourceSpotId,
      payload,
      metadataFrame
    );
    const payloadFrame = payloadView(payload.payload);
    const { packetName, contentType } = payload;
    await this.enqueueLogicalMulticast(
      {
        command: M6bServiceWireCommand.logicalMulticast,
        wire: {
          command: 'logicalMulticast',
          logicalMulticast: {
            metadata: metadataFrame,
            payloadDescriptor: { packetName, contentType }
          }
        },
        sourceRoutingId: this.nodeRid,
        sourceNodeGeneration: this.nodeGeneration,
        parts: [header, payloadFrame]
      },
      { kind: 'logicalMulticast', channelName, topic, sourceSpotId }
    );
    const targets = this.raw.topology
      .peers()
      .filter(
        (peer) =>
          peer.descriptor.channels.some(
            (channel) => channel.name === channelName && channel.weight > 0
          ) && this.raw.isPeerRouteReady(peer.descriptor.nodeRoutingId)
      );
    const reporter = this.dispatchErrors;
    const captureFailures = reporter?.captureEnabled() === true;
    for (const target of targets) {
      // Remote admission ends at the source outbound transport queue. The
      // receiver's Spot queue and handler completion are not publish results.
      const accepted = await this.raw.sendService(target.descriptor.nodeRoutingId, [
        header,
        payloadFrame
      ]);
      if (!accepted) {
        if (captureFailures) {
          reporter.report({
            surface: ZLinkDispatchErrorSurface.SpotRoute,
            messageKind: ZLinkDispatchMessageKind.Send,
            reason: this.closed
              ? ZLinkDispatchErrorReason.Shutdown
              : this.raw.isPeerRouteReady(target.descriptor.nodeRoutingId)
                ? ZLinkDispatchErrorReason.Backpressure
                : ZLinkDispatchErrorReason.StaleTarget,
            action: ZLinkDispatchErrorAction.Drop,
            meshName: this.dispatchErrorMeshName,
            channelName,
            topic,
            targetRid: target.descriptor.nodeRoutingId
          });
        }
      }
    }
  }

  async sendToSpot(
    sourceSpotId: string,
    requested: ServiceDirectSpotRouteFence | undefined,
    payload: ServiceApplicationPayloadInput
  ): Promise<number> {
    const target =
      requested !== undefined && routingIdsEqual(requested.targetNodeRid, this.nodeRid)
        ? requested
        : requested === undefined
          ? undefined
          : this.acceptSpotAuthority(requested);
    if (target === undefined) {
      return SubmitResult.NotFound;
    }
    const header = encodeSpotHeader(
      'spotSend',
      sourceSpotId,
      target,
      undefined,
      {
        high: this.nodeGeneration,
        low: this.nextMessageFollowOperation++
      },
      0,
      payload
    );
    return this.submitOneWay(
      target.targetNodeRid,
      [header, payload.payload],
      target.targetNodeGeneration
    );
  }

  requestToSpot(
    sourceSpotId: string,
    requested: ServiceDirectSpotRouteFence | undefined,
    payload: ServiceApplicationPayload,
    timeoutMs: number,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): ServiceStatefulPendingOperation {
    const pending =
      (requestOperation as PendingOperation<ServiceStatefulResult> | undefined) ??
      this.operations.register(timeoutMs);
    const target =
      requested !== undefined && routingIdsEqual(requested.targetNodeRid, this.nodeRid)
        ? requested
        : requested === undefined
          ? undefined
          : this.acceptSpotAuthority(requested);
    if (target === undefined) {
      const result = internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale);
      if (receiver === undefined) pending.reply(result);
      else receiver.operationCompleted(pending.id, result, undefined);
      return pending;
    }
    const header = encodeSpotHeader(
      'spotRequest',
      sourceSpotId,
      target,
      pending.id,
      {
        high: this.nodeGeneration,
        low: this.nextMessageFollowOperation++
      },
      0,
      payload
    );
    this.submitRequest(
      pending,
      target.targetNodeRid,
      target.targetNodeGeneration,
      [header, payloadView(payload.payload)],
      timeoutMs,
      'spotRequest',
      undefined,
      onAdmitted,
      receiver
    );
    return pending;
  }

  async sendToActor(
    target: ServiceActorRef,
    payload: ServiceApplicationPayloadInput,
    sourceActor?: ServiceActorRef,
    boundSession?: {
      readonly sessionRid: string;
      readonly bindingGeneration: bigint;
      readonly sequence?: bigint;
    },
    routeFence?: ServiceActorRouteFence,
    relay?: import('./service-stateful-wire-codec').ServiceActorRelay
  ): Promise<number> {
    const route = routeFence ?? this.tryActorFence(target);
    if (route === undefined) return SubmitResult.NotFound;
    const header = encodeActorHeader(
      'actorSend',
      route,
      undefined,
      sourceActor,
      boundSession === undefined
        ? undefined
        : {
            ...boundSession,
            sequence: boundSession.sequence ?? this.nextSessionSequence++
          },
      relay?.operation ?? { high: this.nodeGeneration, low: this.nextMessageFollowOperation++ },
      relay?.hopCount ?? 0,
      payload
    );
    return this.submitOneWay(target.nodeRid, [header, payload.payload], route.targetNodeGeneration);
  }

  requestToActor(
    target: ServiceActorRef,
    payload: ServiceApplicationPayload,
    timeoutMs: number,
    sourceActor?: ServiceActorRef,
    boundSession?: {
      readonly sessionRid: string;
      readonly bindingGeneration: bigint;
      readonly sequence?: bigint;
    },
    submitted?: ZLinkBoundSessionSubmission,
    onAdmitted?: () => void,
    routeFence?: ServiceActorRouteFence,
    requestOperation?: PendingOperation<unknown>,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>,
    relay?: import('./service-stateful-wire-codec').ServiceActorRelay,
    preSubmitAbortSignal?: AbortSignal
  ): ServiceStatefulPendingOperation {
    const operation = relay?.operation ?? {
      high: this.nodeGeneration,
      low: this.nextMessageFollowOperation++
    };
    const pending =
      (requestOperation as PendingOperation<ServiceStatefulResult> | undefined) ??
      this.operations.register(timeoutMs);
    this.operations.setContext(pending.id, operation);
    const route = routeFence ?? this.tryActorFence(target);
    if (route === undefined) {
      const result = internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorRouteNotFound);
      if (receiver !== undefined) receiver.operationCompleted(pending.id, result, undefined);
      else pending.reply(result);
      return pending;
    }
    const source =
      boundSession === undefined
        ? undefined
        : {
            ...boundSession,
            sequence: boundSession.sequence ?? this.nextSessionSequence++
          };
    if (
      source !== undefined &&
      relay === undefined &&
      !routingIdsEqual(target.nodeRid, this.nodeRid) &&
      pending.isPending()
    ) {
      const key = operationKey(operation);
      this.boundRequests.set(key, {
        id: pending.id,
        actor: target,
        bindingGeneration: source.bindingGeneration,
        sequence: source.sequence,
        ...(submitted === undefined ? {} : { submitted }),
        ...(receiver === undefined ? {} : { receiver })
      });
      pending.signal.addEventListener(
        'abort',
        () => {
          this.boundRequests.delete(key);
        },
        { once: true }
      );
    }
    if (source !== undefined && relay !== undefined && pending.isPending()) {
      this.forwardedBoundRequests.add(pending.id);
      pending.signal.addEventListener(
        'abort',
        () => {
          this.forwardedBoundRequests.delete(pending.id);
        },
        { once: true }
      );
    }
    const due = this.operations.deadline(pending.id);
    const budget = due === undefined ? timeoutMs : Math.max(0, due - performance.now());
    const header = encodeActorHeader(
      'actorRequest',
      route,
      pending.id,
      sourceActor,
      source,
      operation,
      relay?.hopCount ?? 0,
      payload,
      relay === undefined ? BigInt(Date.now() + Math.ceil(budget)) : relay.deadlineUnixMs
    );
    this.submitRequest(
      pending,
      target.nodeRid,
      route.targetNodeGeneration,
      [header, payloadView(payload.payload)],
      timeoutMs,
      'actorRequest',
      undefined,
      onAdmitted,
      receiver,
      preSubmitAbortSignal
    );
    return pending;
  }

  private finishBoundRequest(operation: ServiceWireOperationId, result: ServiceStatefulResult) {
    const key = operationKey(operation);
    const request = this.boundRequests.get(key);
    if (request === undefined) return false;
    this.boundRequests.delete(key);
    if (request.receiver === undefined) return this.operations.reply(request.id, result);
    if (!this.operations.isPending(request.id)) return false;
    request.receiver.operationCompleted(request.id, result, undefined);
    return true;
  }

  private boundSessionReplyRequest(
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionReply' }>
  ) {
    const request = this.boundRequests.get(operationKey(record.operation));
    return request !== undefined &&
      request.bindingGeneration === record.bindingGeneration &&
      request.sequence === record.sequence
      ? request
      : undefined;
  }

  acceptRelocatedActorTerminal(
    operation: { readonly high: bigint; readonly low: bigint },
    replyRouteId: bigint,
    result: ServiceStatefulResult
  ): Promise<'terminalReceived'> | 'terminalReceived' | 'alreadyTerminal' | undefined {
    const bound = this.boundRequests.get(operationKey(operation));
    if (bound !== undefined) {
      if (!this.finishBoundRequest(operation, result)) return 'alreadyTerminal';
      return bound.submitted === undefined
        ? 'terminalReceived'
        : bound.submitted.settled.then(() => 'terminalReceived' as const);
    }
    const original = this.operations.context(replyRouteId);
    if (original?.high !== operation.high || original.low !== operation.low) return undefined;
    return this.operations.reply(replyRouteId, result) ? 'terminalReceived' : 'alreadyTerminal';
  }

  /** @internal */
  private reserveBoundSessionSubmission(
    operation: { readonly high: bigint; readonly low: bigint },
    ingress: RawServiceIngressRecord,
    hostManaged = false
  ): ServiceBoundSessionSubmissionReservation | undefined {
    const key = operationKey(operation);
    const bound = this.boundRequests.get(key);
    const ticket = bound?.submitted;
    if (bound === undefined || ticket === undefined) return undefined;
    const delivery = this.sessionDeliveries.get(actorKey(bound.actor));
    if (delivery === undefined || delivery.binding.bindingGeneration !== bound.bindingGeneration) {
      return undefined;
    }
    let active = this.activeBoundSessionReservations.get(key);
    if (active === undefined) {
      let releaseEmpty!: () => void;
      const empty = new Promise<void>((resolve) => {
        releaseEmpty = resolve;
      });
      active = { count: 0, releaseEmpty, empty, reservations: new Set() };
      this.activeBoundSessionReservations.set(key, active);
      const reservation = active;
      let start!: (turn: ZLinkBoundSessionSubmissionTurn) => void;
      const ready = new Promise<ZLinkBoundSessionSubmissionTurn>((resolve) => {
        start = resolve;
      });
      ticket.setTurn(ready);
      void delivery.egress
        .run(async () => {
          start((submit) => submit());
          await reservation.empty;
          ticket.clearTurn(ready);
        })
        .catch((error: unknown) => {
          this.reportSessionSubmissionError(ingress, bound.actor.actorId, error);
        });
    }
    active.count++;
    delivery.pendingTerminalSubmissions.count++;
    let released = false;
    const reservation: ServiceBoundSessionSubmissionReservation = {
      release: () => {
        if (released) return;
        released = true;
        active!.reservations.delete(reservation);
        active!.count--;
        delivery.pendingTerminalSubmissions.count--;
        if (active!.count === 0) {
          if (this.activeBoundSessionReservations.get(key) === active) {
            this.activeBoundSessionReservations.delete(key);
          }
          active!.releaseEmpty();
        }
      }
    };
    active.reservations.add(reservation);
    if (!hostManaged) {
      void ticket.settled.finally(() => reservation.release());
    }
    return reservation;
  }

  private releaseActiveBoundSessionReservations(): void {
    for (const key of [...this.activeBoundSessionReservations.keys()]) {
      this.releaseActiveBoundSessionReservationsForKey(key);
    }
  }

  private releaseActiveBoundSessionReservationsForKey(key: string): void {
    const active = this.activeBoundSessionReservations.get(key);
    if (active === undefined) return;
    for (const reservation of [...active.reservations]) {
      reservation.release();
    }
  }

  waitForSessionBindingEgress(request: ServiceSessionRelocationSeal): Promise<void> | undefined {
    const delivery = this.sessionDeliveries.get(actorKey(request.actor.actor));
    if (
      delivery === undefined ||
      delivery.binding.bindingGeneration !== request.session.bindingGeneration ||
      !routingIdsEqual(delivery.binding.sessionRid, request.session.sessionRid)
    ) {
      return undefined;
    }
    return delivery.egress.run(async () => {});
  }

  async sendToInstanceSpot(
    route: ServiceInstanceRouteFence,
    payload: ServiceApplicationPayloadInput,
    sourceSpotId?: string,
    metadataFrame?: ServiceMetadataWire,
    instanceIntent = false
  ): Promise<number> {
    return this.submitOneWay(route.targetNodeRid, [
      encodeInstanceSpotHeader(
        route,
        this.nodeGeneration,
        this.nodeRid,
        sourceSpotId,
        'send',
        { high: 0n, low: 0n },
        undefined,
        metadataFrame,
        instanceIntent,
        payload
      ),
      payload.payload
    ]);
  }

  async sendToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    payload: ServiceApplicationPayloadInput,
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadataFrame?: ServiceMetadataWire
  ): Promise<number> {
    const operation = { high: this.nodeGeneration, low: this.nextInstanceOperation++ };
    return await this.submitOneWay(target.targetNodeRid, [
      encodeInstanceSpotActivationHeader(
        target,
        this.nodeGeneration,
        this.nodeRid,
        sourceSpotId,
        'send',
        operation,
        deadlineUnixMs,
        undefined,
        metadataFrame,
        payload
      ),
      payload.payload
    ]);
  }

  requestToInstanceSpot(
    route: ServiceInstanceRouteFence,
    payload: ServiceApplicationPayload,
    timeoutMs: number,
    sourceSpotId?: string,
    metadataFrame?: ServiceMetadataWire,
    instanceIntent = false,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): ServiceStatefulPendingOperation {
    const pending =
      (requestOperation as PendingOperation<ServiceStatefulResult> | undefined) ??
      this.operations.register(timeoutMs);
    const operation = { high: ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE, low: pending.id };
    this.operations.setContext(pending.id, operation);
    this.submitRequest(
      pending,
      route.targetNodeRid,
      route.targetNodeGeneration,
      [
        encodeInstanceSpotHeader(
          route,
          this.nodeGeneration,
          this.nodeRid,
          sourceSpotId,
          'request',
          operation,
          pending.id,
          metadataFrame,
          instanceIntent,
          payload
        ),
        payloadView(payload.payload)
      ],
      timeoutMs,
      'instanceSpotRequest',
      undefined,
      onAdmitted,
      receiver
    );
    return pending;
  }

  requestToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    payload: ServiceApplicationPayload,
    timeoutMs: number,
    sourceSpotId?: string,
    metadataFrame?: ServiceMetadataWire,
    requestOperation?: PendingOperation<unknown>
  ): ServiceStatefulPendingOperation {
    const deadlineUnixMs = BigInt(Date.now() + timeoutMs);
    return this.requestToMissingInstanceSpotFrame(
      target,
      payload,
      deadlineUnixMs,
      sourceSpotId,
      metadataFrame,
      undefined,
      requestOperation
    );
  }

  requestToMissingInstanceSpotFrame(
    target: ServiceInstanceColdActivationTarget,
    payload: ServiceApplicationPayload,
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadataFrame?: ServiceMetadataWire,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): ServiceStatefulPendingOperation {
    const timeoutMs = remainingDeadlineMs(deadlineUnixMs);
    const pending =
      (requestOperation as PendingOperation<ServiceStatefulResult> | undefined) ??
      this.operations.register(timeoutMs);
    this.submitRequest(
      pending,
      target.targetNodeRid,
      target.targetNodeGeneration,
      [
        encodeInstanceSpotActivationHeader(
          target,
          this.nodeGeneration,
          this.nodeRid,
          sourceSpotId,
          'request',
          { high: ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE, low: pending.id },
          deadlineUnixMs,
          pending.id,
          metadataFrame,
          payload
        ),
        payloadView(payload.payload)
      ],
      timeoutMs,
      'instanceSpotRequest',
      undefined,
      onAdmitted
    );
    return pending;
  }

  destroyActor(actor: ServiceActorRef, timeoutMs: number): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    queueMicrotask(() => {
      try {
        const binding = this.registry.binding(actor);
        this.registry.destroyActor(actor);
        if (binding !== undefined) {
          this.sendBoundSessionUnbound(actor, binding);
        }
        pending.reply({
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none
        });
      } catch (error) {
        pending.reply(failure(error));
      }
    });
    return pending;
  }

  private sendBoundSessionUnbound(actor: ServiceActorRef, binding: ServiceSessionBinding): void {
    if (
      binding.sessionOwnerNodeGeneration === undefined ||
      binding.sessionOwnerId === undefined ||
      binding.sessionOwnerLeaseGeneration === undefined
    ) {
      return;
    }
    const header = encodeBoundSessionUnboundHeader(actor, {
      sessionOwnerNodeRid: binding.sessionOwnerNodeRid,
      sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
      sessionOwnerId: binding.sessionOwnerId,
      sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
      sessionRid: binding.sessionRid,
      retiredBindingGeneration: binding.bindingGeneration
    });
    void this.sessionOrder
      .submit(binding, () =>
        this.submitOneWay(binding.sessionOwnerNodeRid, [header], binding.sessionOwnerNodeGeneration)
      )
      .catch(() => {});
    this.sessionOrder.seal(binding);
  }

  async sendActorDestroy(route: ServiceActorRouteFence): Promise<void> {
    const { actor, targetNodeGeneration } = route;
    const header = encodeActorDestroyHeader(this.nextObjectOperationCorrelation++, route);
    if (!(await this.raw.sendApplication(actor.nodeRid, [header], targetNodeGeneration))) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Actor '${actor.actorId}' owner route is unavailable.`
      );
    }
  }

  joinActor(
    actor: ServiceActorRef,
    targetNodeRid: string,
    targetSpot: ServiceSpotRef,
    targetSpotGeneration: bigint,
    payload: ServiceApplicationPayload | undefined,
    timeoutMs: number
  ): ServiceStatefulPendingOperation {
    const deadlineMs = performance.now() + timeoutMs;
    const pending = this.operations.register(timeoutMs, 'registry', undefined, deadlineMs);
    const target = this.trySpotFence(targetNodeRid, {
      ...targetSpot,
      generation: targetSpotGeneration
    });
    this.submitActorJoin(pending, actor, targetNodeRid, target, payload, deadlineMs, false);
    return pending;
  }

  joinActorCanonical(
    actor: ServiceActorRef,
    targetNodeRid: string,
    targetSpot: ServiceSpotRef,
    targetSpotGeneration: bigint,
    request: ServiceApplicationPayload,
    actorFence: ServiceCanonicalActorJoinCandidate['actorFence'],
    local: ServiceCanonicalActorJoinCandidate['local'],
    timeoutMs: number
  ): ServiceStatefulPendingOperation {
    const deadlineMs = performance.now() + timeoutMs;
    const pending = this.operations.register(timeoutMs, 'registry', undefined, deadlineMs);
    const target = this.trySpotFence(targetNodeRid, {
      ...targetSpot,
      generation: targetSpotGeneration
    });
    this.submitActorJoin(pending, actor, targetNodeRid, target, request, deadlineMs, false, {
      request,
      actorFence,
      local
    });
    return pending;
  }

  joinActorEntrySpot(
    actor: ServiceActorRef,
    targetNodeRid: string,
    payload: ServiceApplicationPayload | undefined,
    timeoutMs: number,
    targetFence?: ServiceSpotRouteFence
  ): ServiceStatefulPendingOperation {
    const deadlineMs = performance.now() + timeoutMs;
    const pending = this.operations.register(timeoutMs, 'registry', undefined, deadlineMs);
    this.submitActorJoin(
      pending,
      actor,
      targetNodeRid,
      targetFence ?? (() => this.tryEntrySpotFence(targetNodeRid)),
      payload,
      deadlineMs,
      true
    );
    return pending;
  }

  joinActorEntrySpotCanonical(
    actor: ServiceActorRef,
    targetNodeRid: string,
    request: ServiceApplicationPayload,
    actorFence: ServiceCanonicalActorJoinCandidate['actorFence'],
    local: ServiceCanonicalActorJoinCandidate['local'],
    timeoutMs: number,
    targetFence?: ServiceSpotRouteFence
  ): ServiceStatefulPendingOperation {
    const deadlineMs = performance.now() + timeoutMs;
    const pending = this.operations.register(timeoutMs, 'registry', undefined, deadlineMs);
    this.submitActorJoin(
      pending,
      actor,
      targetNodeRid,
      targetFence ?? (() => this.tryEntrySpotFence(targetNodeRid)),
      request,
      deadlineMs,
      true,
      { request, actorFence, local }
    );
    return pending;
  }

  leaveActor(
    actor: ServiceActorRef,
    expectedMembershipEpoch: bigint,
    expectedAuthorityOwnerGeneration: bigint,
    timeoutMs: number
  ): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    queueMicrotask(() => {
      try {
        const transition = this.registry.leaveActor(
          actor,
          expectedMembershipEpoch,
          expectedAuthorityOwnerGeneration
        );
        this.enqueueActorControl(transition.actor.spot.spotId, {
          kind: 'actorControl',
          lifecycleKind: ActorLifecycleKind.Left,
          previousActor: transition.actor.ref,
          currentActor: transition.actor.ref,
          previousSpotId: transition.previousSpot.spotId,
          currentSpotId: transition.currentSpot.spotId,
          previousSpotGeneration: transition.previousSpot.generation,
          currentSpotGeneration: transition.currentSpot.generation,
          previousMembershipEpoch: transition.previousMembershipEpoch,
          currentMembershipEpoch: transition.currentMembershipEpoch,
          resultCode: 0
        });
        pending.reply({
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none
        });
      } catch (error) {
        pending.reply(failure(error));
      }
    });
    return pending;
  }

  bindSession(
    sessionRid: string,
    actor: ServiceActorRef,
    timeoutMs: number,
    deliver: ServiceSessionDelivery['deliver'],
    onBindingReplaced?: ServiceSessionDelivery['onBindingReplaced'],
    actorAuthority?: StreamSessionActorAuthorityFence,
    close?: () => Promise<void>,
    activation?: SessionBindingActivation
  ): ServiceStatefulPendingOperation {
    const deadlineMs = performance.now() + timeoutMs;
    const pending = this.operations.register(timeoutMs, 'registry', undefined, deadlineMs);
    const sessionOwner = this.localSessionOwner();
    if (sessionOwner === undefined) {
      pending.reply(
        failure(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RouteNotConnected,
            `Session owner '${this.nodeRid}' has no live MeshNode descriptor.`
          )
        )
      );
      return pending;
    }
    const deliveryKey = actorKey(actor);
    const previousDelivery = this.sessionDeliveries.get(deliveryKey);
    const previousBinding = previousDelivery?.binding;
    const generation =
      previousBinding !== undefined &&
      sameActorRef(previousBinding.actor, actor) &&
      routingIdsEqual(previousBinding.sessionRid, sessionRid) &&
      routingIdsEqual(previousBinding.sessionOwnerNodeRid, sessionOwner.nodeRid) &&
      previousBinding.sessionOwnerNodeGeneration === sessionOwner.nodeGeneration
        ? previousBinding.bindingGeneration
        : this.nextSessionSequence++;
    const localBinding = {
      actor,
      sessionRid,
      sessionOwnerNodeRid: sessionOwner.nodeRid,
      sessionOwnerNodeGeneration: sessionOwner.nodeGeneration,
      sessionOwnerId: sessionOwner.ownerId,
      sessionOwnerLeaseGeneration: sessionOwner.leaseGeneration,
      bindingGeneration: generation,
      membershipEpoch: this.registry.actor(actor.actorId)?.membershipEpoch ?? 1n
    };
    const attempts = this.pendingSessionDeliveries.get(deliveryKey);
    const existing = attempts?.get(generation);
    if (existing?.activationResult !== undefined && existing.delivery === previousDelivery) {
      // A repeated bind joins the installed delivery until its first activation completes.
      pending.setSignal(activation?.signal);
      void existing.activationResult.then((result) => {
        if (!pending.isPending()) return;
        const owner = this.localSessionOwner();
        if (
          owner === undefined ||
          !sessionOwnerFenceMatches(owner, localBinding) ||
          this.sessionDeliveries.get(deliveryKey) !== previousDelivery ||
          !sameSessionBinding(existing.delivery.binding, localBinding)
        ) {
          pending.reply(
            internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale)
          );
          return;
        }
        pending.reply(result);
      });
      return pending;
    }
    const delivery: ServiceSessionDelivery = {
      egress:
        previousDelivery !== undefined && sameSessionBinding(previousDelivery.binding, localBinding)
          ? previousDelivery.egress
          : new ZLinkStateLane(),
      pendingTerminalSubmissions:
        previousDelivery !== undefined && sameSessionBinding(previousDelivery.binding, localBinding)
          ? previousDelivery.pendingTerminalSubmissions
          : { count: 0 },
      binding: localBinding,
      deliver,
      ...(close === undefined ? {} : { close }),
      ...(activation?.onUnbound === undefined ? {} : { unbind: activation.onUnbound }),
      ...(onBindingReplaced === undefined ? {} : { onBindingReplaced })
    };
    if (routingIdsEqual(actor.nodeRid, this.nodeRid)) {
      void (async () => {
        const applicationJobOwner = await this.raw.reserveLocalIngress(0);
        try {
          const route =
            actorAuthority === undefined ? this.actorFence(actor) : { actor, ...actorAuthority };
          const accepted = this.acceptSessionBinding(
            {
              applicationJobOwner
            },
            localBinding,
            route,
            (terminalResult, failureCode, binding, tail) => {
              if (terminalResult === RequestResult.Ok && binding !== undefined) {
                const current = this.sessionDeliveries.get(deliveryKey);
                if (current !== undefined && !sameSessionBinding(current.binding, binding)) {
                  this.retiredSessionDeliveries.set(sessionDeliveryKey(current.binding), current);
                }
                this.sessionDeliveries.set(deliveryKey, { ...delivery, binding });
              }
              pending.reply({
                terminalResult,
                failureCode,
                ...(binding === undefined
                  ? {}
                  : {
                      streamBinding: {
                        bindingGeneration: binding.bindingGeneration,
                        authorityOwnerGeneration: route.authorityOwnerGeneration
                      }
                    }),
                ...(tail?.kind === 'streamBindRejected'
                  ? { failureMessage: tail.rejectionMessage }
                  : {})
              });
            }
          );
          if (!accepted) {
            pending.reply(
              failure(
                createInternalFrameworkException(
                  ZLinkFrameworkInternalErrorKind.SpotMoving,
                  `Actor '${actor.actorId}' no longer accepts session bindings.`
                )
              )
            );
          }
        } finally {
          applicationJobOwner.close();
        }
      })().catch((error: unknown) => pending.reply(failure(error)));
      return pending;
    }

    let bindingActorFence: ServiceActorRouteFence;
    let header: Buffer;
    try {
      bindingActorFence =
        actorAuthority === undefined ? this.actorFence(actor) : { actor, ...actorAuthority };
      header = encodeBoundSessionBindHeader(pending.id, bindingActorFence, sessionRid, {
        state: 'active',
        generation
      });
    } catch (error) {
      pending.replyFailure(error);
      return pending;
    }
    const byGeneration = attempts ?? new Map<bigint, PendingSessionDelivery>();
    const finish = (accepted: boolean) => {
      if (byGeneration.get(generation) !== attempt) return;
      byGeneration.delete(generation);
      if (byGeneration.size === 0) this.pendingSessionDeliveries.delete(deliveryKey);
      activation?.signal.removeEventListener('abort', attempt.cancel);
      const current = this.sessionDeliveries.get(deliveryKey);
      if (!accepted && current === delivery) this.sessionDeliveries.delete(deliveryKey);
      for (const { submit } of attempt.queue.splice(0)) {
        submit(accepted && current === delivery ? delivery : undefined);
      }
    };
    const attempt: PendingSessionDelivery = {
      delivery,
      queue: [],
      cancel: () => {
        finish(false);
        if (pending.isPending()) {
          pending.reply(
            internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale)
          );
        }
      }
    };
    existing?.cancel();
    byGeneration.set(generation, attempt);
    this.pendingSessionDeliveries.set(deliveryKey, byGeneration);
    activation?.signal.addEventListener('abort', attempt.cancel, { once: true });
    if (activation?.signal.aborted === true) {
      attempt.cancel();
      return pending;
    }
    void this.requestDurableOperation(
      actor.nodeRid,
      [header],
      pending.id,
      'streamBind',
      pending,
      bindingActorFence.targetNodeGeneration
    ).then(
      (reply) => this.completeRemoteReply(pending, actor.nodeRid, 'streamBind', undefined, reply),
      (error) => pending.replyFailure(error)
    );
    return Object.assign(Object.create(pending) as ServiceStatefulPendingOperation, {
      promise: pending.promise.then(
        (result) => {
          const current = this.sessionDeliveries.get(deliveryKey);
          const owner = this.localSessionOwner();
          if (
            result.terminalResult !== RequestResult.Ok ||
            result.streamBinding?.bindingGeneration !== generation ||
            this.closed ||
            byGeneration.get(generation) !== attempt ||
            owner === undefined ||
            !sessionOwnerFenceMatches(owner, localBinding) ||
            (current !== undefined &&
              current !== previousDelivery &&
              (!sameSessionOwnerIdentity(current.binding, localBinding) ||
                current.binding.bindingGeneration >= generation))
          ) {
            finish(false);
            return result.terminalResult === RequestResult.Ok
              ? internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale)
              : result;
          }
          if (current !== undefined && !sameSessionBinding(current.binding, localBinding)) {
            this.retiredSessionDeliveries.set(sessionDeliveryKey(current.binding), current);
          }
          this.rememberActorRoute({
            ...bindingActorFence,
            authorityOwnerGeneration: result.streamBinding.authorityOwnerGeneration
          });
          this.sessionDeliveries.set(deliveryKey, delivery);
          for (const [older, other] of byGeneration) {
            if (older < generation) other.cancel();
          }
          // Session–Actor binding §5 orders the entire batch on the binding's egress lane.
          if (activation === undefined) {
            finish(true);
          } else {
            attempt.activationResult = activation.ready.then(
              (accepted) => {
                finish(accepted);
                return result;
              },
              () => {
                attempt.cancel();
                return internalFrameworkWireReply(
                  ZLinkFrameworkInternalErrorKind.ActorLocationStale
                );
              }
            );
          }
          return result;
        },
        (error) => {
          finish(false);
          throw error;
        }
      )
    });
  }

  private pendingSessionDelivery(
    actor: Pick<ServiceActorRef, 'actorId' | 'generation'>,
    generation: bigint,
    current: ServiceSessionDelivery | undefined
  ): PendingSessionDelivery | undefined {
    const attempt = this.pendingSessionDeliveries.get(actorKey(actor))?.get(generation);
    if (current?.binding.bindingGeneration === generation && current !== attempt?.delivery) {
      return undefined;
    }
    return attempt;
  }

  deferBindingSeal(request: ServiceSessionRelocationSeal, resume: () => void): boolean {
    if (this.pendingSessionDeliveries.size === 0) return false;
    const actor = request.actor.actor;
    const attempt = this.pendingSessionDelivery(
      actor,
      request.session.bindingGeneration,
      this.sessionDeliveries.get(actorKey(actor))
    );
    if (
      attempt === undefined ||
      !routingIdsEqual(attempt.delivery.binding.sessionRid, request.session.sessionRid)
    ) {
      return false;
    }
    this.deferSessionDelivery(attempt, resume);
    return true;
  }

  private deferSessionDelivery(
    attempt: PendingSessionDelivery,
    submit: (current?: ServiceSessionDelivery) => void
  ): void {
    const { queue } = attempt;
    queue.push({ submit });
  }

  private enqueueSessionDelivery<T>(
    delivery: ServiceSessionDelivery,
    submit: () => Promise<T>
  ): Promise<T> {
    // This FIFO orders Core submission; transport preparation may consult another owner's lane.
    return delivery.egress.run(() => startOutsideStateLane(submit));
  }

  private enqueueBoundSessionSubmission<T>(
    delivery: ServiceSessionDelivery,
    submit: () => Promise<T>,
    onStale: () => Promise<T> = () => {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
    }
  ): Promise<T> {
    return this.enqueueSessionDelivery(delivery, () => {
      if (this.closed) throw new ZLinkBackendResultError('submit', SubmitResult.Terminated);
      const current = this.sessionDeliveries.get(actorKey(delivery.binding.actor));
      if (
        current !== delivery &&
        (current === undefined || !sameSessionBinding(current.binding, delivery.binding))
      ) {
        return onStale();
      }
      return submit();
    });
  }

  captureSessionSubmission(
    binding: ServiceSessionBinding
  ):
    | (<T>(submit: () => Promise<T>, turn?: ZLinkBoundSessionSubmissionTurn) => Promise<T>)
    | undefined {
    const delivery = this.sessionDeliveries.get(actorKey(binding.actor));
    if (delivery === undefined || !sameSessionBinding(delivery.binding, binding)) return undefined;
    return (submit, turn) =>
      turn === undefined
        ? this.enqueueBoundSessionSubmission(delivery, submit)
        : turn(() => this.submitBoundSessionInTurn(delivery, submit));
  }

  private submitBoundSessionInTurn<T>(
    delivery: ServiceSessionDelivery,
    submit: () => Promise<T>
  ): Promise<T> {
    if (this.closed) throw new ZLinkBackendResultError('submit', SubmitResult.Terminated);
    const current = this.sessionDeliveries.get(actorKey(delivery.binding.actor));
    if (
      current !== delivery &&
      (current === undefined || !sameSessionBinding(current.binding, delivery.binding))
    ) {
      throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
    }
    return submit();
  }

  private submitRemoteClose(
    binding: ServiceSessionBinding,
    header: Buffer,
    pending: ServiceStatefulPendingOperation
  ): Promise<readonly Buffer[]> {
    return this.sessionOrder.publish(
      binding,
      (release) => {
        if (!pending.isPending()) throw new OperationCancelledError(pending.id, 'Close ended.');
        return requestDurableService(
          this.raw,
          binding.sessionOwnerNodeRid,
          [header],
          pending,
          'boundSessionClose',
          undefined,
          undefined,
          release,
          binding.sessionOwnerNodeGeneration
        );
      },
      false
    );
  }

  closeBoundSession(
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number
  ): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    const binding = this.registry.binding(actor);
    if (binding === undefined) {
      pending.reply(
        internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorSessionNotBound)
      );
      return pending;
    }
    const header = encodeBoundSessionCloseHeader(pending.id, actor, {
      sessionOwnerNodeRid: binding.sessionOwnerNodeRid,
      sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration!,
      sessionOwnerId: binding.sessionOwnerId!,
      sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration!,
      sessionRid: binding.sessionRid,
      retiredBindingGeneration: expectedBindingGeneration
    });
    const reply = routingIdsEqual(binding.sessionOwnerNodeRid, this.nodeRid)
      ? this.requestLocalInfrastructure([header], pending.id, pending)
      : this.submitRemoteClose(binding, header, pending);
    void reply.then(
      (parts) =>
        this.completeRemoteReply(
          pending,
          binding.sessionOwnerNodeRid,
          'boundSessionClose',
          undefined,
          parts
        ),
      (error) => pending.replyFailure(error)
    );
    return pending;
  }

  releaseSessionDelivery(binding: ServiceStreamSessionBinding): void {
    const key = actorKey(binding.actor);
    const delivery = this.sessionDeliveries.get(key);
    if (delivery !== undefined && sameSessionBinding(delivery.binding, binding)) {
      this.sessionDeliveries.delete(key);
    }
    this.retiredSessionDeliveries.delete(sessionDeliveryKey(binding));
  }

  unbindSession(
    sessionRid: string,
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number,
    onAdmitted?: () => void,
    preSubmitAbortSignal?: AbortSignal
  ): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    const attempt = this.pendingSessionDeliveries
      .get(actorKey(actor))
      ?.get(expectedBindingGeneration);
    if (attempt !== undefined && routingIdsEqual(attempt.delivery.binding.sessionRid, sessionRid)) {
      attempt.cancel();
    }
    const delivery = this.sessionDeliveries.get(actorKey(actor));
    if (
      delivery === undefined ||
      !routingIdsEqual(delivery.binding.sessionRid, sessionRid) ||
      delivery.binding.bindingGeneration !== expectedBindingGeneration
    ) {
      pending.reply(internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale));
      return pending;
    }
    this.sessionDeliveries.delete(actorKey(actor));
    if (routingIdsEqual(actor.nodeRid, this.nodeRid)) {
      try {
        this.registry.unbindSession(actor, expectedBindingGeneration);
        pending.reply({
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none
        });
      } catch (error) {
        pending.reply(failure(error));
      }
      return pending;
    }
    const route = this.actorFence(actor);
    const header = encodeBoundSessionBindHeader(pending.id, route, sessionRid, {
      state: 'tombstone',
      retiredGeneration: expectedBindingGeneration
    });
    this.submitRequest(
      pending,
      actor.nodeRid,
      route.targetNodeGeneration,
      [header],
      timeoutMs,
      'streamUnbind',
      undefined,
      onAdmitted,
      undefined,
      preSubmitAbortSignal
    );
    return pending;
  }

  sessionBindings(sessionRid: string): readonly ServiceStreamSessionBinding[] {
    // This host owns these Sessions: their lease is its current one, not the one at bind (§5).
    const currentLease = this.sessionOwnerDescriptors?.local()?.leaseGeneration;
    return [...this.sessionDeliveries.values()]
      .map((value) => value.binding)
      .filter((binding) => routingIdsEqual(binding.sessionRid, sessionRid))
      .map((binding) => {
        const owner = requireSessionOwnerIdentity(binding);
        return {
          ...binding,
          sessionOwnerNodeGeneration: owner.nodeGeneration,
          sessionOwnerId: owner.ownerId,
          sessionOwnerLeaseGeneration: currentLease ?? owner.leaseGeneration
        };
      });
  }

  allSessionBindings(): readonly ServiceSessionBinding[] {
    return [...this.sessionDeliveries.values()].map((value) => value.binding);
  }

  async sendSessionToActor(
    sessionRid: string,
    actor: ServiceActorRef,
    payload: ServiceApplicationPayload
  ): Promise<number> {
    const delivery = this.sessionDeliveries.get(actorKey(actor));
    if (delivery === undefined || !routingIdsEqual(delivery.binding.sessionRid, sessionRid)) {
      return SubmitResult.NotFound;
    }
    return this.sendToActor(actor, payload, undefined, {
      sessionRid,
      bindingGeneration: delivery.binding.bindingGeneration
    });
  }

  async sendBoundSession(
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    payload: ServiceApplicationPayloadInput
  ): Promise<number> {
    // Session–Actor binding §5: the Actor owner selects the registered route by
    // binding generation. The Session owner decides whether to submit the push.
    const registered = this.registry.binding(actor);
    const binding =
      registered?.bindingGeneration === expectedBindingGeneration ? registered : undefined;
    if (binding !== undefined) {
      const actorFence = this.tryActorFence(actor);
      if (actorFence === undefined) return SubmitResult.InvalidState;
      if (!routingIdsEqual(binding.sessionOwnerNodeRid, this.nodeRid)) {
        const header = encodeBoundSessionSendHeader(actorFence, expectedBindingGeneration, payload);
        try {
          return await this.sessionOrder.submit(binding, () =>
            this.submitOneWay(
              binding.sessionOwnerNodeRid,
              [header, payload.payload],
              binding.sessionOwnerNodeGeneration
            )
          );
        } catch (error) {
          if (
            error instanceof ZLinkFrameworkException &&
            internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.RouteNotConnected
          ) {
            return SubmitResult.NotConnected;
          }
          throw error;
        }
      }
    }

    try {
      const delivered = await this.submitBoundSessionPush(
        this.nodeRid,
        actor.actorId,
        expectedBindingGeneration,
        { ...payload, payload: materializeRecordPayload(payload.payload) },
        binding === undefined ? undefined : this.sessionDeliveries.get(actorKey(actor))
      );
      return delivered ? SubmitResult.Ok : SubmitResult.NotConnected;
    } catch (error) {
      return localSubmitFailure(error);
    }
  }

  expireOperations(nowMs: number, turnDeadlineMs: number): number {
    return this.requests === undefined && nowMs >= this.operations.nextDeadlineMs()
      ? this.operations.expire(nowMs, turnDeadlineMs)
      : 0;
  }

  get pendingOperationCount(): number {
    return this.operations.size;
  }

  /** The next stateful request expiry, as a lower bound. */
  nextMaintenanceDeadlineMs(): number {
    return this.requests === undefined ? this.operations.nextDeadlineMs() : Infinity;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    const shutdownError = createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
      'The target stopped before creation completed.'
    );
    this.creationShutdown.abort(shutdownError);
    this.operations.close();
    // End waiting Spot queues once so job slots release immediately and late work cannot publish.
    // Remote requests receive no wire reply after close (replyFailure checks !this.closed).
    const queues = [...this.pendingInstanceActivations.values()];
    this.pendingInstanceActivations.clear();
    for (const queue of queues) queue.end?.(shutdownError);
    for (const attempts of this.pendingSessionDeliveries.values()) {
      for (const attempt of attempts.values()) attempt.cancel();
    }
    this.sessionOrder.close();
    this.releaseActiveBoundSessionReservations();
    for (const request of this.boundRequests.values()) request.submitted?.settle();
    this.boundRequests.clear();
    this.forwardedBoundRequests.clear();
    this.sessionDeliveries.clear();
    this.retiredSessionDeliveries.clear();
    this.appliedReplacementNotices.clear();
    this.instanceIntents.clear();
    this.admittedUserSpotOperations.clear();
    this.actorRoutes.clear();
    this.spotRoutes.clear();
    this.directSpotRoutes.clear();
    this.relocatedOwners.clear();
    for (const state of this.spotMessageFollow.values()) {
      this.endWaitingSpotMessages(state);
    }
    this.spotMessageFollow.clear();
    this.acceptedPublishes.clear();
  }

  cancelPendingOperations(reason: unknown): void {
    this.creationShutdown.abort(reason);
    const pendingBoundRequests = [...this.boundRequests.entries()];
    this.operations.failAll(reason);
    for (const [key, request] of pendingBoundRequests) {
      this.releaseActiveBoundSessionReservationsForKey(key);
      request.submitted?.settle();
    }
    this.boundRequests.clear();
    this.forwardedBoundRequests.clear();
  }

  /** @internal */
  async ingress(record: RawServiceIngressRecord): Promise<RawServicePumpResult | undefined> {
    if (record.wire.command === undefined) {
      return 'protocolError';
    }
    if (record.command === M6bServiceWireCommand.replyRelay) {
      const relay = projectMaintenanceReplyRelay(record.wire, record.parts[1]);
      record.boundSessionReservation = this.reserveBoundSessionSubmission(
        relay.operation,
        record,
        true
      );
      return undefined;
    }
    try {
      const decoded = this.withRelocatedOwner(decodeStatefulHeader(record.wire), record);
      const payloadFrame = record.parts[1];
      const metadataFrame = statefulIngressMetadata(record);
      const replyReservation =
        decoded.kind === 'boundSessionReply' && this.boundSessionReplyRequest(decoded) !== undefined
          ? this.reserveBoundSessionSubmission(decoded.operation, record)
          : undefined;
      try {
        return await this.handleIngress(record, decoded, payloadFrame, metadataFrame, () =>
          replyReservation?.release()
        );
      } catch (error) {
        replyReservation?.release();
        if (
          decoded.kind === 'instanceSpot' &&
          decoded.activation === 'missing' &&
          (error instanceof ZLinkFrameworkException || error instanceof ServiceStaleGenerationError)
        ) {
          this.finishMissingInstanceActivationFailure(
            record,
            decoded,
            error,
            undefined,
            payloadFrame
          );
          return 'infrastructure';
        }
        const correlation = statefulCorrelation(decoded);
        if (correlation !== undefined) {
          const result = failure(error);
          writeTerminalErrorReply(record.applicationJobOwner, () =>
            this.replyWire(record, correlation, result.terminalResult, result.failureCode)
          );
          return 'infrastructure';
        }
        const kind =
          error instanceof ZLinkFrameworkException ? internalFrameworkErrorKind(error) : undefined;
        if (
          decoded.kind === 'actorSend' &&
          (error instanceof ServiceStaleGenerationError ||
            kind === ZLinkFrameworkInternalErrorKind.RequestTargetNotFound ||
            kind === ZLinkFrameworkInternalErrorKind.ActorLocationStale)
        ) {
          this.reportActorIngressRejection(record, decoded, payloadFrame!, error);
          if (kind === ZLinkFrameworkInternalErrorKind.ActorLocationStale) return 'dropped';
        }
        if (error instanceof ServiceStaleGenerationError) return 'protocolError';
        if (error instanceof ZLinkFrameworkException) {
          if (
            kind === ZLinkFrameworkInternalErrorKind.RequestTargetNotFound ||
            kind === ZLinkFrameworkInternalErrorKind.SpotMoving ||
            kind === ZLinkFrameworkInternalErrorKind.SpotGenerationStale
          ) {
            if (decoded.kind === 'instanceSpotFollow') {
              return this.reportInstanceSpotDrop(decoded, decoded.target.spot.spotId, error);
            }
            if (decoded.kind === 'instanceSpot') {
              const spotId =
                decoded.activation === 'ready'
                  ? decoded.route.targetSpotId
                  : decoded.target.targetSpotId;
              this.reportInstanceSpotDrop(decoded, spotId, error);
              if (
                decoded.activation === 'ready' &&
                decoded.operationKind === 'send' &&
                this.registry.isRetiredInstanceSpot(spotId)
              ) {
                return 'dropped';
              }
            }
            return 'protocolError';
          }
        }
        throw error;
      }
    } catch (error) {
      if (error instanceof ServiceWireProtocolError) return 'protocolError';
      throw error;
    }
  }

  async handleIngress(
    ingress: RawServiceIngressRecord,
    record: ServiceStatefulWireRecord,
    payloadFrame: Buffer | undefined,
    metadataFrame?: ServiceMetadataWire,
    rejectBoundSessionReply?: () => void
  ): Promise<RawServicePumpResult> {
    switch (record.kind) {
      case 'messageFollow': {
        if (
          record.source.kind !== record.target.kind ||
          record.target.authorityOwnerGeneration <= record.source.authorityOwnerGeneration
        ) {
          throw new ServiceWireProtocolError(
            'Message Follow target owner generation must increase at every hop.'
          );
        }
        if (!routingIdsEqual(record.source.targetNodeRid, ingress.sourceRoutingId)) {
          throw new ServiceWireProtocolError(
            'Message Follow sender does not match the source route target.'
          );
        }
        const admitted = this.raw.topology.peer(record.source.targetNodeRid);
        if (admitted?.descriptor.lifecycleGeneration !== record.source.targetNodeGeneration) {
          throw new ServiceWireProtocolError(
            'Message Follow source route is not the current admitted peer.'
          );
        }
        const targetGeneration = routingIdsEqual(record.target.targetNodeRid, this.nodeRid)
          ? this.nodeGeneration
          : this.raw.topology.peer(record.target.targetNodeRid)?.descriptor.lifecycleGeneration;
        if (targetGeneration !== record.target.targetNodeGeneration) {
          throw new ServiceWireProtocolError(
            'Message Follow target route is not the current topology target.'
          );
        }
        if (record.source.kind === 'actor') {
          this.messageFollowHandler?.(record);
        } else {
          const directKey = directSpotKey(record.source.spot.spotId);
          const current = this.directSpotRoutes.get(directKey);
          if (current !== undefined && sameMessageFollowSpotSource(current, record.source)) {
            this.directSpotRoutes.delete(directKey);
            const exactKey = spotKey(record.source.spot);
            const exact = this.spotRoutes.get(exactKey);
            if (exact !== undefined && sameMessageFollowSpotSource(exact, record.source)) {
              this.spotRoutes.delete(exactKey);
            }
          }
        }
        return 'infrastructure';
      }
      case 'spotSend':
      case 'spotRequest': {
        const followed = this.holdOrRelaySpotMessage(ingress, record);
        if (followed !== undefined) return followed;
        return this.enqueueDirectSpotMessage(ingress, record, payloadFrame!);
      }
      case 'actorSend':
      case 'actorRequest': {
        const budget = actorRequestBudget(record.deadlineUnixMs);
        const actor =
          record.boundSession === undefined
            ? this.validateActorMessageFence(record.target, ingress, record, payloadFrame)
            : this.validateActorFence(record.target);
        if (actor === undefined) return 'infrastructure';
        if (record.boundSession !== undefined) {
          if (
            !this.registry.acceptBoundSessionSequence(
              record.target.actor,
              record.boundSession,
              record.messageFollowHopCount === 0 ? ingress.sourceRoutingId : undefined,
              record.messageFollowHopCount === 0
                ? (ingress.sourceNodeGeneration ??
                    (routingIdsEqual(ingress.sourceRoutingId, this.nodeRid)
                      ? this.nodeGeneration
                      : undefined))
                : undefined
            )
          ) {
            const error = new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.InvalidOperation,
              'Bound Session relay sequence does not increase.'
            );
            const reporter = this.dispatchErrors;
            if (record.kind === 'actorRequest') {
              if (reporter?.captureEnabled() === true) {
                reporter.report({
                  surface: ZLinkDispatchErrorSurface.StreamSession,
                  messageKind: ZLinkDispatchMessageKind.Request,
                  reason: ZLinkDispatchErrorReason.StaleTarget,
                  action: ZLinkDispatchErrorAction.ReplyError,
                  meshName: this.dispatchErrorMeshName,
                  sourceRid: ingress.sourceRoutingId,
                  actorId: record.target.actor.actorId,
                  correlationId: record.correlation?.toString(),
                  error
                });
              }
              const result = failure(error);
              writeTerminalErrorReply(ingress.applicationJobOwner, () =>
                this.replyWire(
                  ingress,
                  record.correlation!,
                  result.terminalResult,
                  result.failureCode
                )
              );
              return 'infrastructure';
            }
            const tracePoint = flowIfEnabled(reporter?.flow, ZLinkMessageFlowOutcome.Dropped);
            if (tracePoint !== undefined) {
              tracePoint.trace({
                outcome: ZLinkMessageFlowOutcome.Dropped,
                surface: ZLinkDispatchErrorSurface.StreamSession,
                messageKind: ZLinkDispatchMessageKind.Send,
                packetName: serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame!)
                  .packetName,
                ...(this.dispatchErrorMeshName === undefined
                  ? {}
                  : { meshName: this.dispatchErrorMeshName }),
                ...(record.correlation === undefined
                  ? {}
                  : { correlationId: record.correlation.toString() }),
                sourceRid: ingress.sourceRoutingId,
                actorId: record.target.actor.actorId,
                streamSessionId: record.boundSession.sessionRid,
                errorReason: ZLinkDispatchErrorReason.StaleTarget
              });
            }
            return 'application';
          }
        }
        return this.enqueueApplicationFrame(
          ingress,
          `actor:${actor.ref.actorId}\0${actor.ref.generation}`,
          payloadFrame!,
          {
            receiveKind:
              record.kind === 'actorSend' ? ReceiveKind.ActorSend : ReceiveKind.ActorRequest,
            operationKind: record.kind === 'actorRequest' ? OperationKind.ActorRequest : 0,
            ...(record.correlation === undefined ? {} : { correlation: record.correlation }),
            ...(record.sourceActor === undefined
              ? {}
              : { sourceActor: { ...record.sourceActor, nodeRid: ingress.sourceRoutingId } }),
            ...(record.boundSession === undefined
              ? {}
              : { sourceBindingGeneration: record.boundSession.bindingGeneration }),
            targetActor: actor.ref,
            ...(metadataFrame === undefined ? {} : { applicationMetadata: metadataFrame }),
            messageFollowOrigin: {
              get requestSource() {
                return ingress.requestSource;
              },
              ...this.boundRequestAcknowledgment(ingress, record),
              target: record.target,
              sourceNodeRid: ingress.sourceRoutingId,
              originalOperation: record.operation,
              ...budget,
              hopCount: record.messageFollowHopCount,
              boundSession: record.boundSession,
              originalReplyRouteId: record.correlation ?? 0n
            },
            ...(record.kind === 'actorRequest'
              ? { reply: this.actorReplyPort(ingress, record) }
              : {})
          }
        );
      }
      case 'logicalMulticast':
        this.enqueueLogicalMulticastFrame(
          { ...ingress, applicationJobOwner: undefined },
          record,
          requireApplicationJobOwner(ingress)
        );
        return 'application';
      case 'actorDestroy':
        if (
          routingIdsEqual(record.actor.actor.nodeRid, this.nodeRid) &&
          record.actor.targetNodeGeneration === this.nodeGeneration
        ) {
          this.userSpotOperationHandler?.destroyActor?.(record.actor);
        }
        return 'infrastructure';
      case 'actorJoin':
        this.validateSpotFence(record.target);
        return this.enqueueActorJoin(ingress, record, payloadFrame);
      case 'boundSessionBind':
        return await this.replySessionBind(ingress, record);
      case 'boundSessionClose':
        return await this.handleBoundSessionClose(ingress, record);
      case 'boundSessionUnbound':
        return await this.handleBoundSessionUnbound(ingress, record);
      case replacementAuthorityCommand:
        return this.handleBoundSessionReplaced(ingress, record);
      case 'boundSessionReply': {
        const request = this.boundSessionReplyRequest(record);
        if (request !== undefined) {
          const result = this.resultFromReply(
            record.terminalResult,
            record.failureCode,
            payloadFrame === undefined
              ? undefined
              : serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame),
            undefined,
            ingress.sourceRoutingId,
            undefined
          );
          if (!this.finishBoundRequest(record.operation, result)) rejectBoundSessionReply?.();
        } else rejectBoundSessionReply?.();
        return 'infrastructure';
      }
      case 'boundSessionSend':
        return await this.deliverBoundSession(ingress, record, payloadFrame);
      case instancePlacementCommand: {
        if (record.activation === 'ready' && record.operationKind === 'send') {
          if (this.spotMessageFollow.size > 0) {
            const route = this.findSpotMessageFollow(
              instanceRouteAsDirectRoute(record.route),
              'instanceSpot'
            );
            if (route === null) {
              return this.reportInstanceSpotDrop(
                record,
                record.route.targetSpotId,
                instanceSpotFollowUnavailable(record.route.targetSpotId)
              );
            }
            if (route?.target !== undefined) {
              this.validateInstanceIngress(ingress, record);
              return await this.relayInstanceSpotOneWay(
                record,
                route.target,
                0,
                serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame!),
                metadataFrame
              );
            }
          }
          const local = this.enqueueReadyInstanceSend(
            ingress,
            record,
            payloadFrame!,
            metadataFrame
          );
          if (local !== undefined) return local;
        }
        return this.enqueueInstanceSpot(ingress, record, payloadFrame!, metadataFrame);
      }
      case 'instanceSpotFollow': {
        const local = this.enqueueReadyInstanceSend(ingress, record, payloadFrame!, metadataFrame);
        if (local !== undefined) return local;
        const next = this.findSpotMessageFollow(record.target, 'instanceSpot')?.target;
        if (next === undefined) {
          throw instanceSpotFollowUnavailable(record.target.spot.spotId);
        }
        return await this.relayInstanceSpotOneWay(
          record,
          next,
          record.messageFollowHopCount,
          serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame!),
          metadataFrame
        );
      }
      case userSpotCreateCommand:
      case 'userSpotClose':
      case 'actorCreate':
        return this.handleUserSpotOperation(ingress, record, payloadFrame);
    }
  }

  private enqueueReadyInstanceSend(
    ingress: RawServiceIngressRecord,
    record:
      | ServiceReadyInstanceRecord
      | Extract<ServiceStatefulWireRecord, { kind: 'instanceSpotFollow' }>,
    payloadFrame: Buffer,
    metadataFrame?: ServiceMetadataWire
  ): RawServicePumpResult | undefined {
    const target = record.kind === 'instanceSpot' ? record.route : record.target;
    let route = this.readyInstanceSendRoute(target);
    const admission =
      route === undefined
        ? this.relocationRequestAdmission?.({
            kind: 'instanceSpot',
            target: 'targetSpotId' in target ? instanceRouteAsDirectRoute(target) : target,
            sender: ingress
          })
        : undefined;
    route ??= this.readyInstanceSendRoute(target);
    const staged =
      route === undefined &&
      admission?.kind === 'instanceSpot' &&
      (record.kind === 'instanceSpotFollow' ||
        admission.fromSource ||
        record.route.ownerId === admission.route.ownerId)
        ? admission
        : undefined;
    const localRoute = route ?? staged?.route;
    if (localRoute === undefined) return undefined;

    const message: ServiceReadyInstanceRecord =
      record.kind === 'instanceSpot'
        ? { ...record, route: localRoute }
        : {
            kind: 'instanceSpot',
            activation: 'ready',
            instanceIntent: false,
            operationKind: 'send',
            operation: { high: 0n, low: 0n },
            sourceNodeRid: record.sourceNodeRid,
            sourceNodeGeneration: record.sourceNodeGeneration,
            ...(record.sourceSpotId === undefined ? {} : { sourceSpotId: record.sourceSpotId }),
            route: localRoute
          };
    if (staged === undefined) {
      return this.enqueueInstanceSpot(ingress, message, payloadFrame, metadataFrame);
    }
    if (!staged.fromSource) this.validateInstanceIngress(ingress, message);
    // The confirmation callback runs in a microtask after synchronous enqueue assigns queued.
    let queued: RawServicePumpResult | undefined;
    const confirmed = Promise.resolve().then(async () => {
      if (queued !== 'application') return false;
      const authorityOwnerGeneration = await staged.confirm();
      if (typeof authorityOwnerGeneration !== 'bigint') return false;
      Object.assign(message, { route: { ...message.route, authorityOwnerGeneration } });
      ingress.onAdmitted?.();
      return true;
    });
    // The Spot gate reports a rejection, even if confirmation settles before dispatch.
    void confirmed.catch(() => undefined);
    queued = this.enqueueActivatedInstanceSpot(
      ingress,
      message,
      payloadFrame,
      {
        ref: {
          spotId: staged.target.targetSpotId,
          generation: staged.target.objectGeneration
        }
      },
      undefined,
      this.instanceApplicationTerminalCompletion(staged.target),
      metadataFrame,
      staged.target,
      { activation: staged.activation, confirmed }
    );
    return queued;
  }

  private readyInstanceSendRoute(
    fence: ServiceInstanceRouteFence | ServiceSpotRouteFence
  ): ServiceInstanceRouteFence | undefined {
    const direct = 'targetSpotId' in fence;
    const spotId = direct ? fence.targetSpotId : fence.spot.spotId;
    const route = this.instanceIntents.get(spotId)?.route;
    if (route === undefined) return undefined;
    const matches = direct
      ? sameInstanceOwnerIdentity(route, fence)
      : sameDirectSpotRouteIdentity(instanceRouteAsDirectRoute(route), fence);
    return matches ? route : undefined;
  }

  private async relayInstanceSpotOneWay(
    source: ServiceInstanceSpotFollowSource,
    target: ServiceSpotRouteFence,
    previousHop: number,
    payload: ServiceApplicationPayload,
    metadataFrame?: ServiceMetadataWire
  ): Promise<RawServicePumpResult> {
    const hop = nextSpotMessageFollowHop(previousHop);
    if (hop === undefined) {
      return this.reportInstanceSpotDrop(
        source,
        target.spot.spotId,
        instanceSpotFollowUnavailable(target.spot.spotId)
      );
    }
    const parts = encodeInstanceSpotFollow(source, target, hop, payload, metadataFrame);
    if (
      !(await this.raw.sendApplication(target.targetNodeRid, parts, target.targetNodeGeneration))
    ) {
      return this.reportInstanceSpotDrop(
        source,
        target.spot.spotId,
        instanceSpotFollowUnavailable(target.spot.spotId)
      );
    }
    return 'infrastructure';
  }

  private reportInstanceSpotDrop(
    source: ServiceInstanceSpotFollowSource,
    spotId: string,
    error: unknown
  ): 'dropped' {
    const reporter = this.dispatchErrors;
    if (reporter?.captureEnabled() === true) {
      reporter.report({
        surface: ZLinkDispatchErrorSurface.InstanceSpot,
        messageKind: ZLinkDispatchMessageKind.Send,
        reason: ZLinkDispatchErrorReason.StaleTarget,
        action: ZLinkDispatchErrorAction.Drop,
        meshName: this.dispatchErrorMeshName,
        sourceRid: source.sourceNodeRid,
        spotId,
        error
      });
    }
    return 'dropped';
  }

  private enqueueInstanceSpot(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>,
    payloadFrame: Buffer,
    metadataFrame?: ServiceMetadataWire,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>
  ): RawServicePumpResult {
    if (record.activation === 'ready') {
      const followed = this.holdOrRelaySpotMessage(ingress, record, localReply);
      if (followed !== undefined) return followed;
      if (
        this.joinPendingInstanceActivation(ingress, record, payloadFrame, metadataFrame, localReply)
      ) {
        return 'infrastructure';
      }
    }
    if (record.activation === 'missing' && this.asyncInstanceAuthority !== undefined) {
      const ownedIngress = keepWaitingIngress(ingress);
      void this.continueMissingInstanceActivation(
        ownedIngress,
        record,
        payloadFrame,
        localReply,
        metadataFrame
      ).finally(() => ownedIngress.applicationJobOwner?.close());
      ingress.onAdmitted?.();
      return 'infrastructure';
    }
    if (
      record.activation === 'ready' &&
      this.needsInstanceApplicationMaterialization(ingress, record)
    ) {
      const ownedIngress = keepWaitingIngress(ingress);
      void this.continueReadyInstanceMaterialization(
        ownedIngress,
        record,
        payloadFrame,
        localReply,
        metadataFrame
      ).finally(() => ownedIngress.applicationJobOwner?.close());
      ingress.onAdmitted?.();
      return 'infrastructure';
    }
    const spot = this.requireInstanceActivation(ingress, record);
    const applicationTarget =
      record.activation === 'missing'
        ? {
            targetSpotId: record.target.targetSpotId,
            stableType: record.target.stableType,
            objectGeneration: spot.ref.generation
          }
        : this.instanceApplicationTarget(record);
    return this.enqueueActivatedInstanceSpot(
      ingress,
      record,
      payloadFrame,
      spot,
      localReply,
      this.instanceApplicationTerminalCompletion(applicationTarget),
      metadataFrame
    );
  }

  /**
   * A message to a Ready Spot takes its place behind the messages that already wait for the queue
   * of the Spot to open.
   */
  private joinPendingInstanceActivation(
    ingress: RawServiceIngressRecord,
    record: ServiceReadyInstanceRecord,
    payloadFrame: Buffer,
    metadataFrame?: ServiceMetadataWire,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>
  ): boolean {
    if (this.pendingInstanceActivations.size === 0) return false;
    const spotId = record.route.targetSpotId;
    const queue = this.pendingInstanceActivations.get(spotId);
    if (queue === undefined) return false;
    this.validateInstanceIngress(ingress, record);
    // A one-way message to a Ready Spot has no operation of its own.
    const operation =
      record.operationKind === 'request'
        ? instanceOperationKey(record)
        : `send:${++queue.nextSendId}`;
    if (queue.participants.has(operation)) return true;
    const ownedIngress = { ...keepWaitingIngress(ingress), onAdmitted: undefined };
    const admit = (): void => {
      this.enqueueInstanceSpot(ownedIngress, record, payloadFrame, metadataFrame, localReply);
    };
    const fail = (error: unknown): void => {
      if (record.operationKind !== 'request') {
        this.reportInstanceSpotDrop(record, spotId, error);
        return;
      }
      this.replyFailure(ownedIngress, record.replyRouteId, error, localReply);
    };
    const close = (error: unknown): void => {
      fail(error);
      ownedIngress.applicationJobOwner?.close();
    };
    void new Promise<void>((resolve, reject) => {
      queue.participants.set(operation, {
        admit,
        retry: admit,
        close,
        resolve,
        reject
      });
    })
      .catch(fail)
      .finally(() => ownedIngress.applicationJobOwner?.close());
    ingress.onAdmitted?.();
    return true;
  }

  private needsInstanceApplicationMaterialization(
    ingress: RawServiceIngressRecord,
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'ready' }
    >
  ): boolean {
    const lifecycle = this.instanceApplicationLifecycle;
    if (lifecycle === undefined) return false;
    const { intent } = this.requireReadyInstanceApplicationRoute(ingress, record);
    if (
      this.instanceApplicationLifecycle?.isIdleEvicting?.({
        targetSpotId: record.route.targetSpotId,
        stableType: intent.instanceType
      }) === true
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Instance Spot '${record.route.targetSpotId}' is entering idle eviction.`
      );
    }
    const applicationTarget = {
      targetSpotId: record.route.targetSpotId,
      stableType: intent.instanceType
    };
    return !lifecycle.isMaterialized(applicationTarget);
  }

  enqueueActivatedInstanceSpot(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>,
    payloadFrame: Buffer,
    spot: Pick<ServiceSpotState, 'ref'>,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>,
    onTerminalCompletion?: NonNullable<ServiceStatefulMailboxData['onTerminalCompletion']>,
    metadataFrame?: ServiceMetadataWire,
    applicationTargetOverride?: ServiceInstanceApplicationTarget,
    spotTargetAdmission?: ServiceSpotTargetAdmission
  ): RawServicePumpResult {
    const directReply =
      record.operationKind === 'request'
        ? (localReply ??
          (ingress.requestSequence === undefined
            ? undefined
            : this.replyPort(ingress, record.replyRouteId)))
        : undefined;
    const applicationTarget =
      applicationTargetOverride ??
      (record.activation === 'missing'
        ? {
            targetSpotId: record.target.targetSpotId,
            stableType: record.target.stableType,
            objectGeneration: spot.ref.generation
          }
        : this.instanceApplicationTarget(record));
    let deferredReply: Parameters<NonNullable<ServiceStatefulMailboxData['reply']>> | undefined;
    const terminalCompletion =
      onTerminalCompletion === undefined
        ? undefined
        : async () => {
            try {
              await onTerminalCompletion();
            } finally {
              if (deferredReply !== undefined && directReply !== undefined) {
                directReply(...deferredReply);
              }
            }
          };
    const result = this.enqueueApplicationFrame(ingress, `spot:${spot.ref.spotId}`, payloadFrame, {
      receiveKind: ReceiveKind.InstanceSpotActivation,
      operationKind: record.operationKind === 'request' ? OperationKind.InstanceSpotRequest : 0,
      ...(record.operationKind === 'request' ? { correlation: record.replyRouteId } : {}),
      ...(record.sourceSpotId === undefined ? {} : { sourceSpotId: record.sourceSpotId }),
      targetSpot: spot.ref,
      activationRecord: record,
      ...(spotTargetAdmission === undefined ? {} : { spotTargetAdmission }),
      ...(record.activation === 'missing' && record.operationKind === 'request'
        ? { deadlineUnixMs: record.deadlineUnixMs }
        : {}),
      ...(metadataFrame === undefined ? {} : { applicationMetadata: metadataFrame }),
      ...(terminalCompletion === undefined ? {} : { onTerminalCompletion: terminalCompletion }),
      ...(record.operationKind === 'request' && directReply !== undefined
        ? {
            reply:
              onTerminalCompletion === undefined
                ? directReply
                : (...reply: Parameters<NonNullable<ServiceStatefulMailboxData['reply']>>) => {
                    deferredReply = reply;
                    return true;
                  }
          }
        : {})
    });
    if (onTerminalCompletion !== undefined && result === 'application') {
      this.instanceApplicationLifecycle?.beginTerminal(applicationTarget);
    }
    return result;
  }

  async continueMissingInstanceActivation(
    ingress: RawServiceIngressRecord,
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    payloadFrame: Buffer,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>,
    metadataFrame?: ServiceMetadataWire
  ): Promise<void> {
    const fail = (error: unknown): void => {
      this.finishMissingInstanceActivationFailure(ingress, record, error, localReply, payloadFrame);
    };
    const close = (error: unknown): void => {
      fail(error);
      ingress.applicationJobOwner?.close();
    };
    try {
      this.validateInstanceIngress(ingress, record);
      await this.activateMissingInstanceAsync(
        record,
        (activation) => {
          const target = this.instanceApplicationTarget(record, activation.route.objectGeneration);
          const admitted = this.enqueueActivatedInstanceSpot(
            ingress,
            record,
            payloadFrame,
            activation.spot,
            localReply,
            this.instanceApplicationTerminalCompletion(target),
            metadataFrame,
            target
          );
          if (admitted !== 'application') {
            throw new Error('Activated Instance message was not admitted to the local queue.');
          }
        },
        close
      );
    } catch (error) {
      fail(error);
    }
  }

  private async continueReadyInstanceMaterialization(
    ingress: RawServiceIngressRecord,
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'ready' }
    >,
    payloadFrame: Buffer,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>,
    metadataFrame?: ServiceMetadataWire
  ): Promise<void> {
    const fail = (error: unknown): void => {
      if (ingress.command === M6bServiceWireCommand.instanceSpotFollow) {
        this.reportInstanceSpotDrop(record, record.route.targetSpotId, error);
        return;
      }
      if (record.operationKind === 'request')
        this.replyFailure(ingress, record.replyRouteId, error, localReply);
    };
    const close = (error: unknown): void => {
      if (record.operationKind !== 'request') {
        this.reportInstanceSpotDrop(record, record.route.targetSpotId, error);
      } else {
        fail(error);
      }
      ingress.applicationJobOwner?.close();
    };
    try {
      if (!this.acceptsLocalMissingInstancePlacement()) {
        // A stale Ready route must not rematerialize an Instance Spot on a
        // node that has already withdrawn placement admission for relocation.
        throw new ServiceStaleGenerationError('spot', record.route.targetSpotId);
      }
      const { intent, route } = this.requireReadyInstanceApplicationRoute(ingress, record);
      const { targetSpotId } = record.route;
      const stableType = intent.instanceType;
      const operation =
        record.operationKind === 'request' ? instanceOperationKey(record) : 'send:0';
      await this.openInstanceSpot(
        targetSpotId,
        stableType,
        operation,
        ({ spot, route: opened }) => {
          const target = this.instanceApplicationTarget({ ...record, route: opened });
          const admitted = this.enqueueActivatedInstanceSpot(
            ingress,
            record,
            payloadFrame,
            spot,
            localReply,
            this.instanceApplicationTerminalCompletion(target),
            metadataFrame,
            target
          );
          if (admitted !== 'application') {
            throw new Error('Rematerialized Instance message was not admitted to the local queue.');
          }
        },
        async (open, setReady, isActive) => {
          setReady(true);
          await this.instanceApplicationLifecycle?.materialize(
            { targetSpotId, stableType },
            route.objectGeneration
          );
          if (!isActive()) return;
          open(this.rematerializedInstance(ingress, record, stableType));
        },
        close
      );
    } catch (error) {
      fail(error);
    }
  }

  private rematerializedInstance(
    ingress: RawServiceIngressRecord,
    record: ServiceReadyInstanceRecord,
    stableType: string
  ): ServiceInstanceActivation {
    const followed = ingress.command === M6bServiceWireCommand.instanceSpotFollow;
    const latest = followed
      ? this.readyInstanceSendRoute(instanceRouteAsDirectRoute(record.route))
      : this.instanceIntents.get(record.route.targetSpotId)?.route;
    if (followed && latest === undefined) {
      throw instanceSpotFollowUnavailable(record.route.targetSpotId);
    }
    const route =
      latest !== undefined && sameInstanceApplicationOwner(latest, record.route)
        ? latest
        : record.route;
    this.publishCommittedInstanceRoute(stableType, route);
    return { spot: this.requireInstanceActivation(ingress, { ...record, route }), route };
  }

  instanceApplicationTerminalCompletion(
    target: ServiceInstanceApplicationTarget
  ): (() => Promise<void>) | undefined {
    const lifecycle = this.instanceApplicationLifecycle;
    if (lifecycle === undefined) return undefined;
    return async () => {
      const authorityReleased = await lifecycle.completeTerminal(target);
      if (!authorityReleased) return;
      const current = this.instanceIntents.get(target.targetSpotId);
      if (
        current?.instanceType === target.stableType &&
        current.route.objectGeneration === target.objectGeneration
      ) {
        this.forgetClosedInstanceRoute(current.route);
      }
    };
  }

  private instanceApplicationTarget(
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>,
    missingObjectGeneration?: bigint
  ): ServiceInstanceApplicationTarget {
    if (record.activation === 'missing') {
      if (missingObjectGeneration === undefined) {
        throw new ServiceStaleGenerationError('spot', record.target.targetSpotId);
      }
      return {
        targetSpotId: record.target.targetSpotId,
        stableType: record.target.stableType,
        objectGeneration: missingObjectGeneration
      };
    }
    const intent = this.instanceIntents.get(record.route.targetSpotId);
    if (intent === undefined) {
      throw new ServiceStaleGenerationError('spot', record.route.targetSpotId);
    }
    return {
      targetSpotId: record.route.targetSpotId,
      stableType: intent.instanceType,
      objectGeneration: record.route.objectGeneration
    };
  }

  finishMissingInstanceActivationFailure(
    ingress: RawServiceIngressRecord,
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    error: unknown,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>,
    payloadFrame?: Buffer
  ): void {
    if (record.operationKind === 'request') {
      if (record.deadlineUnixMs <= BigInt(Date.now())) return;
      if (error instanceof InstanceMaterializationFailure && payloadFrame !== undefined) {
        const header = decodeChannelHeader(
          decodeMultipartParts(payloadFrame, ZLinkBufferMessage.fromOwned)
        );
        const cause = error.failure;
        const parts = encodeChannelErrorReplyParts(
          header,
          cause instanceof AggregateError && cause.errors.length > 0 ? cause.errors[0] : cause
        );
        const reply = localReply ?? this.replyPort(ingress, record.replyRouteId);
        writeTerminalErrorReply(ingress.applicationJobOwner, () =>
          reply(RequestResult.Ok, 0, {
            packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
            contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
            payload: encodeMultipartPayload(
              parts.map((part) => (typeof part === 'object' && 'data' in part ? part.data() : part))
            )
          })
        );
        return;
      }
      this.replyFailure(ingress, record.replyRouteId, error, localReply);
      return;
    }
    const reporter = this.dispatchErrors;
    const tracePoint = flowIfEnabled(reporter?.flow, ZLinkMessageFlowOutcome.Dropped);
    if (tracePoint === undefined && reporter?.captureEnabled() !== true) return;
    const reason = isAbortError(error)
      ? ZLinkDispatchErrorReason.Shutdown
      : dispatchReasonFromError(error);
    // Decode the retained first message only after diagnostics accepts the terminal.
    // Detached local and remote activation share this owner and its explicit flow.
    const payload =
      payloadFrame === undefined
        ? undefined
        : serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame);
    const header =
      payload?.contentType === SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        ? decodeChannelHeader(
            decodeMultipartParts(payloadFrame!, ZLinkBufferMessage.fromOwned),
            reporter?.flow.flowCreationEnabled()
          )
        : undefined;
    const context = {
      surface: ZLinkDispatchErrorSurface.InstanceSpot,
      messageKind: ZLinkDispatchMessageKind.Send,
      meshName: this.dispatchErrorMeshName,
      sourceRid: record.sourceNodeRid,
      spotId: record.target.targetSpotId,
      instanceSpotType: record.target.stableType,
      activationState: 'activating' as const,
      packetName: header?.messageName ?? payload?.packetName,
      flowId: header?.flowId,
      flowOrigin: header?.flowOrigin
    };
    tracePoint?.trace({
      ...context,
      outcome: ZLinkMessageFlowOutcome.Dropped,
      errorReason:
        reason === ZLinkDispatchErrorReason.Shutdown
          ? reason
          : error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
            ? 'activation_timeout'
            : 'activation_rejected',
      ...dispatchErrorDetails(error)
    });
    if (reporter?.captureEnabled() === true) {
      reporter.report({
        ...context,
        reason,
        action: ZLinkDispatchErrorAction.Drop,
        error
      });
    }
  }

  private requireInstanceActivation(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>
  ): ServiceSpotState {
    const readyRoute = record.activation === 'ready' ? record.route : undefined;
    const spotId =
      readyRoute?.targetSpotId ??
      (record.activation === 'missing' ? record.target.targetSpotId : undefined);
    if (spotId === undefined) throw new ServiceStaleGenerationError('spot', 'unknown');
    this.validateInstanceIngress(ingress, record);
    if (record.activation === 'missing') {
      return this.activateMissingInstance(record);
    }
    const { intent, route } = this.requireReadyInstanceApplicationRoute(ingress, record);
    const spot =
      this.registry.spot(route.targetSpotId) ??
      this.registry.restoreSpot(
        {
          spotId: route.targetSpotId,
          generation: route.objectGeneration
        },
        'instance',
        intent.instanceType,
        route.authorityOwnerGeneration
      );
    if (
      spot.state !== 'ready' ||
      spot.kind !== 'instance' ||
      spot.stableType !== intent.instanceType ||
      spot.ref.generation !== route.objectGeneration ||
      spot.authorityOwnerGeneration !== route.authorityOwnerGeneration
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Instance Spot '${route.targetSpotId}' is not projected from its current Ready authority.`
      );
    }
    return spot;
  }

  private requireReadyInstanceApplicationRoute(
    ingress: RawServiceIngressRecord,
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'ready' }
    >
  ): { readonly intent: ServiceInstanceIntent; readonly route: ServiceInstanceRouteFence } {
    this.validateInstanceIngress(ingress, record);
    let intent = this.instanceIntents.get(record.route.targetSpotId);
    if (intent === undefined) {
      // If the local ready projection already carries the exact object and owner
      // fence from the received route, publish that validated projection.
      // An absent Ready projection cannot validate the received owner fence.
      const local = this.registry.spot(record.route.targetSpotId);
      if (
        local?.kind === 'instance' &&
        local.state === 'ready' &&
        routeMatchesLocal(record.route, local, this.nodeRid, this.nodeGeneration)
      ) {
        this.publishCommittedInstanceRoute(local.stableType, record.route);
        intent = this.instanceIntents.get(record.route.targetSpotId);
      }
    }
    if (intent === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Instance Spot '${record.route.targetSpotId}' has no current Ready authority.`
      );
    }
    const current = intent.route;
    if (current.objectGeneration < record.route.objectGeneration) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
        `Instance Spot '${record.route.targetSpotId}' is behind the requested object generation.`
      );
    }
    if (!sameInstanceApplicationOwner(current, record.route)) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Instance Spot '${record.route.targetSpotId}' is owned by a different current route.`
      );
    }
    if (
      current.objectGeneration === record.route.objectGeneration &&
      current.authorityOwnerGeneration !== record.route.authorityOwnerGeneration
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Instance Spot '${record.route.targetSpotId}' has a different authority owner fence.`
      );
    }
    return { intent, route: current };
  }

  validateInstanceIngress(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: typeof instancePlacementCommand }>
  ): void {
    // The raw MeshNode already validated the forwarding peer's current connection.
    if (ingress.command === M6bServiceWireCommand.instanceSpotFollow) return;
    if (record.activation === 'ready' && this.relayedByRelocationSource(ingress, record)) return;
    const expectedSourceGeneration = this.ingressSourceGeneration(ingress);
    if (
      !routingIdsEqual(record.sourceNodeRid, ingress.sourceRoutingId) ||
      record.sourceNodeGeneration !== expectedSourceGeneration
    ) {
      if (record.activation === 'ready') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          `Instance Spot '${record.route.targetSpotId}' received a stale source lifecycle fence.`
        );
      }
      throw new ServiceStaleGenerationError('spot', record.target.targetSpotId);
    }
  }

  private activateMissingInstance(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >
  ): ServiceSpotState {
    const target = record.target;
    if (
      !routingIdsEqual(target.targetNodeRid, this.nodeRid) ||
      target.targetNodeGeneration !== this.nodeGeneration ||
      (record.operationKind === 'request' && record.deadlineUnixMs < BigInt(Date.now()))
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    if (this.instanceApplicationLifecycle?.isIdleEvicting?.(target) === true) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const authority = this.instanceAuthority;
    if (authority === undefined) {
      throw new Error('Instance activation authority is not registered.');
    }

    const local = this.registry.spot(target.targetSpotId);
    const current = authority.read(target);
    if (local !== undefined) {
      if (
        local.kind !== 'instance' ||
        local.stableType !== target.stableType ||
        current.kind !== 'ready' ||
        !routeMatchesLocal(current.route, local, this.nodeRid, this.nodeGeneration)
      ) {
        throw new ServiceStaleGenerationError('spot', target.targetSpotId);
      }
      return local;
    }
    if (current.kind === 'ready') {
      throw activationRefused();
    }

    const reserved = authority.reserve(target, record.operation, record.deadlineUnixMs);

    let activation: { readonly spot: ServiceSpotState; readonly created: boolean };
    try {
      activation = this.activateInstanceSpot(
        target.targetSpotId,
        target.stableType,
        reserved.reservation.attempt,
        reserved.reservation.authorityOwnerGeneration
      );
    } catch (error) {
      authority.abort(target, reserved.reservation);
      throw error;
    }
    const committed = authority.commit(target, reserved.reservation, activation.spot);
    if (committed.kind === 'lost') {
      if (activation.created) this.registry.closeSpot(activation.spot.ref);
      throw activationRefused();
    }
    if (!routeMatchesLocal(committed.route, activation.spot, this.nodeRid, this.nodeGeneration)) {
      if (activation.created) this.registry.closeSpot(activation.spot.ref);
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    return activation.spot;
  }

  private localReadyInstance(
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence
  ): ServiceSpotState | undefined {
    const local = this.registry.spot(target.targetSpotId);
    if (
      local !== undefined &&
      (local.kind !== 'instance' || local.stableType !== target.stableType)
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    return local !== undefined &&
      local.state === 'ready' &&
      routeMatchesLocal(route, local, this.nodeRid, this.nodeGeneration)
      ? local
      : undefined;
  }

  /**
   * Admits the message when its Spot is ready. A message that arrives during the activation joins
   * it, and one that repeats a pending operation is dropped (Location runtime §7.1).
   */
  activateMissingInstanceAsync(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    admit: (activation: ServiceInstanceActivation) => void,
    onClose?: (error: unknown) => void
  ): Promise<void> {
    const { targetSpotId, targetMeshName, stableType } = record.target;
    const operation = instanceOperationKey(record);
    const run = (
      open: (activation: ServiceInstanceActivation) => void,
      setReady: (ready: boolean) => void,
      isActive: () => boolean,
      onEnded?: (complete: (error: unknown) => void) => void
    ): Promise<void> => {
      const metric = this.dispatchErrors?.metrics?.startInstanceSpotActivation(
        targetMeshName,
        stableType
      );
      let metricCompleted = false;
      const completeMetric = (outcome: string): void => {
        if (metricCompleted) return;
        metricCompleted = true;
        metric?.complete(outcome);
      };
      onEnded?.((error) => completeMetric(instanceActivationOutcome(error)));
      return this.runMissingInstanceActivation(
        record,
        (activation) => {
          completeMetric('ready');
          open(activation);
        },
        setReady,
        isActive
      ).catch((error: unknown) => {
        completeMetric(instanceActivationOutcome(error));
        throw error;
      });
    };
    const pending = this.pendingInstanceActivations.get(targetSpotId);
    if (pending?.participants.has(operation) === true) return Promise.resolve();
    if (pending !== undefined) {
      return new Promise<void>((resolve, reject) => {
        pending.participants.set(operation, {
          stableType,
          admit,
          start: run,
          close: onClose,
          resolve,
          reject
        });
      });
    }
    return this.openInstanceSpot(targetSpotId, stableType, operation, admit, run, onClose);
  }

  /** Runs `run` for the first message of a Spot and lets later messages wait for the same queue. */
  private openInstanceSpot(
    spotId: string,
    stableType: string,
    operation: string,
    admit: (activation: ServiceInstanceActivation) => void,
    run: (
      open: (activation: ServiceInstanceActivation) => void,
      setReady: (ready: boolean) => void,
      isActive: () => boolean,
      onEnded?: (complete: (error: unknown) => void) => void
    ) => Promise<void>,
    onClose?: (error: unknown) => void
  ): Promise<void> {
    const queue: InstanceSpotQueue = { participants: new Map(), nextSendId: 0, ended: false };
    let headKey = operation;
    // undefined until the Store answers (or a Ready-Spot run declares true).
    let ready: boolean | undefined;
    let completeHead: ((error: unknown) => void) | undefined;
    const setReady = (value: boolean): void => {
      ready = value;
    };
    const isActive = (): boolean => !queue.ended;
    const onEnded = (complete: (error: unknown) => void): void => {
      completeHead = complete;
    };
    const finish = (settle: (participant: InstanceActivationParticipant) => void): void => {
      if (queue.ended) return;
      queue.ended = true;
      completeHead = undefined;
      if (this.pendingInstanceActivations.get(spotId) === queue) {
        this.pendingInstanceActivations.delete(spotId);
      }
      const participants = [...queue.participants.values()];
      queue.participants.clear();
      for (const participant of participants) settle(participant);
    };
    queue.end = (error: unknown): void => {
      const endHead = completeHead;
      finish((participant) => {
        if (participant.close !== undefined) {
          participant.close(error);
          participant.resolve();
          return;
        }
        participant.reject(error);
      });
      endHead?.(error);
    };
    const admitted = new Promise<void>((resolve, reject) => {
      queue.participants.set(operation, { stableType, admit, close: onClose, resolve, reject });
    });
    this.pendingInstanceActivations.set(spotId, queue);
    const startHead = (
      key: string,
      headStableType: string | undefined,
      work: (
        open: (activation: ServiceInstanceActivation) => void,
        setReady: (ready: boolean) => void,
        isActive: () => boolean,
        onEnded?: (complete: (error: unknown) => void) => void
      ) => Promise<void>
    ): void => {
      headKey = key;
      ready = undefined;
      completeHead = undefined;
      void work(
        (activation) => {
          finish((participant) =>
            admitParticipant(participant, headStableType ?? stableType, activation)
          );
        },
        setReady,
        isActive,
        onEnded
      ).catch((error: unknown) => {
        if (queue.ended) return;
        // One place decides §4.2 (shared failure while creating) vs §5 (only the head ends on a Ready Spot).
        if (!(ready ?? this.instanceIntents.has(spotId))) {
          finish(({ reject }) => reject(error));
          return;
        }
        const failed = queue.participants.get(headKey);
        queue.participants.delete(headKey);
        failed?.reject(error);
        advance();
      });
    };
    const advance = (): void => {
      if (queue.ended) return;
      while (queue.participants.size > 0) {
        const [nextKey, next] = queue.participants.entries().next().value as [
          string,
          InstanceActivationParticipant
        ];
        if (next.start !== undefined) {
          this.pendingInstanceActivations.set(spotId, queue);
          startHead(nextKey, next.stableType, next.start);
          return;
        }
        queue.participants.delete(nextKey);
        this.pendingInstanceActivations.delete(spotId);
        try {
          next.retry?.();
          next.resolve();
        } catch (failure) {
          next.reject(failure);
        }
        const opened = this.pendingInstanceActivations.get(spotId);
        if (opened !== undefined && opened !== queue) {
          for (const [restKey, rest] of queue.participants) {
            const targetKey = restKey.startsWith('send:') ? `send:${++opened.nextSendId}` : restKey;
            if (!opened.participants.has(targetKey)) opened.participants.set(targetKey, rest);
          }
          queue.participants.clear();
          queue.ended = true;
          return;
        }
      }
      if (this.pendingInstanceActivations.get(spotId) === queue) {
        this.pendingInstanceActivations.delete(spotId);
      }
      queue.ended = true;
    };
    startHead(operation, stableType, run);
    return admitted;
  }

  private readInstanceAuthority(
    requestDeadline: InstanceActivationDeadline | undefined,
    read: () => Promise<ServiceInstanceAuthorityRead>
  ): Promise<ServiceInstanceAuthorityRead> {
    if (requestDeadline !== undefined) return read();
    // Spec §5: a deadline-less one-way send bounds its Store read by the target's default request timeout.
    const deadline = operationDeadline(BigInt(Date.now() + this.defaultRequestTimeoutMs));
    return awaitWithAbort(read(), deadline.signal)
      .catch((error: unknown) => {
        if (isAbortError(error) && deadline.signal.aborted) throw deadline.signal.reason;
        throw error;
      })
      .finally(() => deadline.close());
  }

  private async runWithOperationDeadline<T>(
    deadlineUnixMs: bigint,
    run: (deadline: InstanceActivationDeadline) => Promise<T>
  ): Promise<T> {
    const deadline = operationDeadline(deadlineUnixMs);
    try {
      deadline.signal.throwIfAborted();
      return await awaitWithAbort(run(deadline), deadline.signal);
    } catch (error) {
      if (isAbortError(error) && deadline.signal.aborted) throw deadline.signal.reason;
      throw error;
    } finally {
      deadline.close();
    }
  }

  /** Calls `open` in the turn that makes the Spot usable, before another message can reach it. */
  async runMissingInstanceActivation(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    open: (activation: ServiceInstanceActivation) => void,
    setReady?: (ready: boolean) => void,
    isActive?: () => boolean
  ): Promise<void> {
    if (record.operationKind !== 'request') {
      return await this.runMissingInstanceActivationCore(
        record,
        open,
        undefined,
        setReady,
        isActive
      );
    }
    return await this.runWithOperationDeadline(record.deadlineUnixMs, (deadline) =>
      this.runMissingInstanceActivationCore(record, open, deadline, setReady, isActive)
    );
  }

  private async runMissingInstanceActivationCore(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    admit: (activation: ServiceInstanceActivation) => void,
    requestDeadline?: InstanceActivationDeadline,
    setReady?: (ready: boolean) => void,
    isActive?: () => boolean
  ): Promise<void> {
    const target = record.target;
    const open = (activation: ServiceInstanceActivation): void => {
      // The deadline already ended this operation and everything that joined it.
      requestDeadline?.signal.throwIfAborted();
      admit(activation);
    };
    if (
      !routingIdsEqual(target.targetNodeRid, this.nodeRid) ||
      target.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const authority = this.asyncInstanceAuthority;
    if (authority === undefined) {
      throw new Error('Async Instance activation authority is not registered.');
    }

    const current = await this.readInstanceAuthority(requestDeadline, () =>
      authority.read(
        target,
        true,
        (route) => this.localReadyInstance(target, route) !== undefined,
        record.operationKind === 'request'
      )
    );
    if (isActive?.() === false) return;
    const local = this.registry.spot(target.targetSpotId);
    if (
      current.kind === 'creating' &&
      current.authority?.allocation.state === 'active' &&
      this.instanceApplicationLifecycle?.isMaterializing?.(target) === true
    ) {
      open({
        spot: { ref: { spotId: target.targetSpotId, generation: current.objectGeneration } },
        route: {
          targetSpotId: target.targetSpotId,
          targetNodeRid: this.nodeRid,
          targetNodeGeneration: this.nodeGeneration,
          objectGeneration: current.objectGeneration,
          authorityOwnerGeneration: current.authorityOwnerGeneration,
          ownerId: current.authority.ownerId,
          leaseGeneration: current.authority.ownerLeaseGeneration,
          storeVersion: current.authority.storeVersion.value
        }
      });
      return;
    }
    if (current.kind === 'ready' && !routingIdsEqual(current.route.targetNodeRid, this.nodeRid)) {
      throw activationRefused();
    }
    if (
      current.kind === 'ready' &&
      current.authority !== undefined &&
      decodeServiceClosingSpotAuthority(current.authority.payload) !== undefined
    ) {
      if (
        current.route.targetNodeGeneration !== this.nodeGeneration ||
        (local !== undefined &&
          !routeMatchesLocal(current.route, local, this.nodeRid, this.nodeGeneration)) ||
        (local === undefined && this.instanceApplicationLifecycle?.isMaterialized(target) !== true)
      ) {
        throw new ServiceStaleGenerationError('spot', target.targetSpotId);
      }
      open({
        spot: { ref: { spotId: target.targetSpotId, generation: current.route.objectGeneration } },
        route: current.route
      });
      return;
    }
    if (!this.acceptsLocalMissingInstancePlacement()) {
      if (current.kind === 'missing' && record.operationKind === 'request') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          'The target is not serving new Instance Spot requests.'
        );
      }
      // A draining or retiring node must not create a successor generation
      // from a stale client route while relocation is publishing its target.
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    if (current.kind === 'ready') {
      if (current.route.targetNodeGeneration !== this.nodeGeneration) {
        throw new ServiceStaleGenerationError('spot', target.targetSpotId);
      }
      // The Store already confirmed this node owns the Ready Spot, so §5 ends only this message on failure.
      setReady?.(true);
      const readyLocal = this.localReadyInstance(target, current.route);
      if (readyLocal === undefined) {
        await this.reconcileReadyInstanceProjection(
          target,
          current.route,
          authority,
          open,
          requestDeadline,
          isActive
        );
      } else {
        open({ spot: readyLocal, route: current.route });
      }
      return;
    }
    // The Store answered missing/creating, so §4.2 shares failure even if a stale local intent remains.
    setReady?.(false);
    const activate = async (deadline: InstanceActivationDeadline): Promise<void> => {
      if (local !== undefined) {
        const lifecycle = this.instanceApplicationLifecycle;
        let materialized = lifecycle === undefined ? undefined : lifecycle.isMaterialized(target);
        const materializing = lifecycle?.isMaterializing?.(target) === true;
        if (local.kind !== 'instance' || local.stableType !== target.stableType) {
          throw new ServiceStaleGenerationError('spot', target.targetSpotId);
        }
        const joinsCreating =
          current.kind === 'creating' &&
          local.ref.generation === current.objectGeneration &&
          local.authorityOwnerGeneration === current.authorityOwnerGeneration;
        if (
          current.kind === 'missing' &&
          !materializing &&
          materialized === true &&
          lifecycle !== undefined
        ) {
          // The durable authority is the ownership source of truth. Its removal
          // can become visible before the route reconciler has discarded the
          // previous application projection. Converge that orphan here before
          // reserving a successor generation; otherwise every activation keeps
          // returning a stale terminal while no owner can make progress.
          await lifecycle.discard(target);
          materialized = lifecycle.isMaterialized(target);
        }
        // The local projection does not decide reservation ownership. Preserve
        // the Creating fence for Reserve, which refuses a competing attempt.
        // Keep fencing an orphan that disposal did not remove.
        if (
          (!joinsCreating && current.kind !== 'missing') ||
          (!joinsCreating && materialized !== false && !materializing)
        ) {
          throw new ServiceStaleGenerationError('spot', target.targetSpotId);
        }
      }
      const { reservation } = await authority.reserve(
        target,
        record.deadlineUnixMs,
        record.operationKind === 'request'
      );
      if (this.closed || deadline.signal.aborted) {
        await authority.abort(target, reservation);
        throw new ZLinkFrameworkException(
          this.closed
            ? ZLinkFrameworkErrorKind.ShuttingDown
            : ZLinkFrameworkErrorKind.DeadlineExceeded,
          this.closed
            ? 'Runtime stopped during Instance activation.'
            : 'Operation deadline exceeded.'
        );
      }

      let activation: { readonly spot: ServiceSpotState; readonly created: boolean } | undefined;
      let route: ServiceInstanceRouteFence;
      try {
        try {
          await this.instanceApplicationLifecycle?.materialize(target, reservation.attempt);
        } catch (error) {
          if (record.operationKind !== 'request') throw error;
          throw new InstanceMaterializationFailure(error);
        }
        if (isActive?.() === false) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'Runtime stopped during Instance activation.'
          );
        }
        deadline.signal.throwIfAborted();
        activation = this.activateInstanceSpot(
          target.targetSpotId,
          target.stableType,
          reservation.attempt,
          reservation.authorityOwnerGeneration
        );
        deadline.claimReady();
        const committed = await authority.commit(target, reservation, activation.spot);
        if (committed.kind === 'lost') throw activationRefused();
        if (
          !routeMatchesLocal(committed.route, activation.spot, this.nodeRid, this.nodeGeneration)
        ) {
          throw new ServiceStaleGenerationError('spot', target.targetSpotId);
        }
        route = committed.route;
      } catch (error) {
        // The ID becomes free only after this attempt left nothing on the node.
        if (activation?.created === true) this.registry.closeSpot(activation.spot.ref);
        try {
          await this.instanceApplicationLifecycle?.discard(target);
        } finally {
          await authority.abort(target, reservation);
        }
        throw error;
      }
      if (isActive?.() === false) return;
      this.publishCommittedInstanceRoute(target.stableType, route);
      open({ spot: activation.spot, route });
    };
    return requestDeadline === undefined
      ? await this.runWithOperationDeadline(record.deadlineUnixMs, activate)
      : await activate(requestDeadline);
  }

  private acceptsLocalMissingInstancePlacement(): boolean {
    const topology = this.raw.topology as unknown as {
      readonly localDescriptor?: () => {
        readonly state: string;
        readonly placementWeight: number;
      };
    };
    const descriptor = topology.localDescriptor?.();
    return (
      descriptor === undefined || (descriptor.state === 'serving' && descriptor.placementWeight > 0)
    );
  }

  private async reconcileReadyInstanceProjection(
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence,
    authority: ServiceAsyncInstanceActivationAuthority,
    open: (activation: ServiceInstanceActivation) => void,
    requestDeadline?: InstanceActivationDeadline,
    isActive?: () => boolean
  ): Promise<void> {
    await this.instanceApplicationLifecycle?.materialize(target, route.objectGeneration);
    if (isActive?.() === false) return;
    const activation = this.activateInstanceSpot(
      target.targetSpotId,
      target.stableType,
      route.objectGeneration,
      route.authorityOwnerGeneration
    );
    if (!routeMatchesLocal(route, activation.spot, this.nodeRid, this.nodeGeneration)) {
      if (activation.created) this.registry.closeSpot(activation.spot.ref);
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const confirmed = await this.readInstanceAuthority(requestDeadline, () =>
      authority.read(target)
    );
    if (isActive?.() === false) return;
    if (confirmed.kind !== 'ready' || !sameInstanceRoute(confirmed.route, route)) {
      if (
        confirmed.kind === 'ready' &&
        !routingIdsEqual(confirmed.route.targetNodeRid, this.nodeRid)
      ) {
        throw activationRefused();
      }
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const current = this.registry.spot(target.targetSpotId);
    if (
      current === undefined ||
      !routeMatchesLocal(confirmed.route, current, this.nodeRid, this.nodeGeneration)
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    this.publishCommittedInstanceRoute(target.stableType, confirmed.route);
    open({ spot: current, route: confirmed.route });
  }

  private publishCommittedInstanceRoute(
    stableType: string,
    route: ServiceInstanceRouteFence
  ): void {
    this.rememberSpotRoute(instanceRouteAsDirectRoute(route));
    this.registerInstanceIntent(stableType, route);
    const target = this.instanceSpotApplicationTarget(route.targetSpotId);
    if (target !== undefined)
      this.instanceApplicationLifecycle?.publish?.({ targetSpotId: route.targetSpotId, ...target });
  }

  private forgetClosedInstanceRoute(route: ServiceInstanceRouteFence): void {
    const local = this.registry.spot(route.targetSpotId);
    if (
      local?.kind === 'instance' &&
      local.ref.generation === route.objectGeneration &&
      local.authorityOwnerGeneration === route.authorityOwnerGeneration
    ) {
      this.registry.closeSpot(local.ref);
    }
    this.forgetSpotRoute(
      { spotId: route.targetSpotId, generation: route.objectGeneration },
      route.authorityOwnerGeneration,
      route.storeVersion
    );
    this.forgetInstanceIntent(
      route.targetSpotId,
      route.objectGeneration,
      route.authorityOwnerGeneration
    );
  }

  private enqueueActorJoin(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'actorJoin' }>,
    payloadFrame: Buffer | undefined
  ): RawServicePumpResult {
    const current = this.registry.actor(record.actor.actor.actorId);
    const previousEpoch = current?.membershipEpoch ?? 0n;
    const actor: ServiceActorRef = {
      ...record.actor.actor,
      nodeRid: this.nodeRid
    };
    const control: ActorControlPayload = {
      kind: 'actorControl',
      lifecycleKind: ActorLifecycleKind.Joined,
      previousActor: current?.ref ?? record.actor.actor,
      currentActor: actor,
      previousSpotId: current?.spot.spotId ?? null,
      currentSpotId: record.target.spot.spotId,
      previousSpotGeneration: current?.spot.generation ?? 0n,
      currentSpotGeneration: record.target.spot.generation,
      previousMembershipEpoch: previousEpoch,
      currentMembershipEpoch: previousEpoch + 1n,
      resultCode: 0,
      canonicalActorJoin: {
        handoffId: canonicalActorJoinHandoffId({
          sourceActorNodeRid: routingIdBytes(record.actor.actor.nodeRid),
          actorId: record.actor.actor.actorId,
          actorGeneration: record.actor.actor.generation,
          sourceActorNodeGeneration: record.actor.targetNodeGeneration,
          correlation: record.correlation
        }),
        actorNodeRid: record.actor.actor.nodeRid,
        actorGeneration: record.actor.actor.generation,
        actorNodeGeneration: record.actor.targetNodeGeneration,
        authorityOwnerGeneration: record.actor.authorityOwnerGeneration,
        ownerLeaseGeneration: record.actor.ownerLeaseGeneration
      }
    };
    const canonicalApplicationPayload =
      payloadFrame === undefined
        ? undefined
        : serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame);
    const applicationFrame = payloadFrame ?? payloadView(emptyPayload().payload);
    return this.enqueueLifecycleFrame(
      ingress,
      `spot:${record.target.spot.spotId}`,
      applicationFrame,
      {
        receiveKind: ReceiveKind.SpotControl,
        operationKind: OperationKind.ActorJoin,
        correlation: record.correlation,
        targetSpot: record.target.spot,
        targetActor: actor,
        kindData: control,
        ...(canonicalApplicationPayload === undefined ? {} : { canonicalApplicationPayload }),
        reply: (terminalResult, failureCode, replyPayload, tail) => {
          return this.replyPort(ingress, record.correlation)(
            terminalResult,
            failureCode,
            replyPayload,
            tail
          );
        }
      }
    );
  }

  private async replySessionBind(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionBind' }>
  ): Promise<RawServicePumpResult> {
    try {
      if (record.binding.state === 'active') {
        const sessionOwner = await this.sessionOwnerOf(
          ingress.sourceRoutingId,
          this.ingressSourceGeneration(ingress)
        );
        // Session-Actor binding §12: a record of this ActorId with another ObjectGeneration is
        // InvalidOperation; every other fence mismatch stays ActorLocationStale (Unavailable).
        const current = this.registry.actor(record.actor.actor.actorId);
        if (current !== undefined && current.ref.generation !== record.actor.actor.generation) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            `Actor '${record.actor.actor.actorId}' binding ObjectGeneration differs from the current Actor.`
          );
        }
        const actor = this.validateActorFence(record.actor);
        const binding = sessionBindingFromWire(
          actor.ref,
          record.sessionRid,
          sessionOwner.nodeRid,
          record.binding.generation,
          actor.membershipEpoch,
          sessionOwner.nodeGeneration,
          sessionOwner.ownerId,
          sessionOwner.leaseGeneration
        );
        const accepted = this.acceptSessionBinding(
          ingress,
          binding,
          record.actor,
          (terminalResult, failureCode, completedBinding, tail) => {
            this.replyWire(
              ingress,
              record.correlation,
              terminalResult,
              failureCode,
              undefined,
              terminalResult === RequestResult.Ok && completedBinding !== undefined
                ? {
                    kind: 'streamBind',
                    bindingGeneration: completedBinding.bindingGeneration,
                    authorityOwnerGeneration: actor.authorityOwnerGeneration
                  }
                : tail
            );
          }
        );
        if (!accepted) {
          const result = failure(
            createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.SpotMoving,
              `Actor '${actor.ref.actorId}' no longer accepts session bindings.`
            )
          );
          this.replyWire(ingress, record.correlation, result.terminalResult, result.failureCode);
        }
      } else {
        this.enqueueSessionBindingTombstone(ingress, record);
      }
    } catch (error) {
      const result = failure(error);
      this.replyWire(ingress, record.correlation, result.terminalResult, result.failureCode);
    }
    return 'infrastructure';
  }

  private acceptSessionBinding(
    ingress: Pick<RawServiceIngressRecord, 'applicationJobOwner'>,
    binding: ServiceSessionBinding,
    actorRoute: ServiceActorRouteFence,
    reply: (
      terminalResult: number,
      failureCode: number,
      binding?: ServiceSessionBinding,
      tail?: ServiceStatefulReplyTail
    ) => void
  ): boolean {
    let completedBinding = binding;
    return this.enqueueActorBindingControl(
      ingress,
      binding,
      actorRoute,
      (terminalResult, failureCode, _payload, tail) => {
        let replacedBinding: ServiceSessionBinding | undefined;
        if (terminalResult === RequestResult.Ok) {
          const current = this.registry.binding(binding.actor);
          try {
            completedBinding = this.registry.installSessionBinding(binding);
            if (current !== completedBinding) replacedBinding = current;
          } catch (error) {
            const result = failure(error);
            reply(result.terminalResult, result.failureCode);
            return false;
          }
        }
        reply(
          terminalResult,
          failureCode,
          terminalResult === RequestResult.Ok ? completedBinding : undefined,
          tail
        );
        if (
          replacedBinding !== undefined &&
          !sameSessionBinding(replacedBinding, completedBinding)
        ) {
          this.sendBoundSessionReplacement(replacedBinding, actorAuthorityFromRoute(actorRoute));
        }
        return true;
      },
      () => completedBinding
    );
  }

  private async handleBoundSessionClose(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionClose' }>
  ): Promise<RawServicePumpResult> {
    if (ingress.requestSequence === undefined) return 'protocolError';
    const generation = record.session.retiredBindingGeneration;
    const current = this.sessionDeliveries.get(actorKey(record.actor));
    const attempt = this.pendingSessionDelivery(record.actor, generation, current);
    const target = attempt?.delivery ?? current;
    const unavailable = () =>
      createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        'The requested session binding is no longer current.'
      );
    const reject = (error: unknown) => {
      const result = failure(error);
      this.replyWire(ingress, record.correlation, result.terminalResult, result.failureCode);
    };
    const valid = (delivery: ServiceSessionDelivery | undefined) => {
      const owner = this.localSessionOwner();
      return (
        owner !== undefined &&
        sessionOwnerFenceMatches(owner, record.session) &&
        delivery?.close !== undefined &&
        exactRetiredDelivery(delivery.binding, record.session)
      );
    };
    const submit = async (delivery?: ServiceSessionDelivery) => {
      try {
        if (delivery === undefined) throw unavailable();
        await this.enqueueBoundSessionSubmission(
          delivery,
          () => {
            const close = delivery.close;
            if (close === undefined || !valid(delivery)) throw unavailable();
            if (
              routingIdsEqual(ingress.sourceRoutingId, this.nodeRid) &&
              !this.operations.isPending(record.correlation)
            ) {
              throw new OperationCancelledError(
                record.correlation,
                'Session close is already terminal.'
              );
            }
            return close();
          },
          () => {
            throw unavailable();
          }
        );
      } catch (error) {
        reject(error);
        return;
      }
      this.replyWire(
        ingress,
        record.correlation,
        RequestResult.Ok,
        ServiceWireFrameworkErrorCode.none
      );
    };
    if (!valid(target)) {
      reject(unavailable());
    } else if (attempt !== undefined) {
      this.deferSessionDelivery(attempt, (delivery) => {
        void submit(delivery).catch((error) =>
          this.reportSessionSubmissionError(ingress, record.actor.actorId, error)
        );
      });
    } else if (target !== undefined && target.pendingTerminalSubmissions.count > 0) {
      void submit(target).catch((error) =>
        this.reportSessionSubmissionError(ingress, record.actor.actorId, error)
      );
    } else {
      await submit(target);
    }
    return 'infrastructure';
  }

  private async handleBoundSessionUnbound(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionUnbound' }>
  ): Promise<RawServicePumpResult> {
    if (ingress.requestSequence !== undefined) return 'protocolError';
    const generation = record.session.retiredBindingGeneration;
    const deliveryKey = actorKey(record.actor);
    const current = this.sessionDeliveries.get(deliveryKey);
    const attempt = this.pendingSessionDelivery(record.actor, generation, current);
    const target = attempt?.delivery ?? current;
    const valid = (delivery: ServiceSessionDelivery | undefined) => {
      const owner = this.localSessionOwner();
      return (
        owner !== undefined &&
        sessionOwnerFenceMatches(owner, record.session) &&
        delivery !== undefined &&
        delivery.binding.actor.generation === record.actor.generation &&
        exactRetiredDelivery(delivery.binding, record.session)
      );
    };
    const submit = async (delivery?: ServiceSessionDelivery) => {
      if (delivery === undefined || !valid(delivery)) return;
      try {
        await this.enqueueBoundSessionSubmission(
          delivery,
          async () => {
            if (!valid(delivery)) return;
            if (this.sessionDeliveries.get(deliveryKey) === delivery) {
              this.sessionDeliveries.delete(deliveryKey);
            }
            this.retiredSessionDeliveries.delete(sessionDeliveryKey(delivery.binding));
            await delivery.unbind?.();
          },
          async () => {}
        );
      } catch {
        // Stale or disconnected session delivery drops command 57 silently.
      }
    };
    if (!valid(target)) {
      return 'infrastructure';
    }
    if (attempt !== undefined) {
      this.deferSessionDelivery(attempt, (delivery) => {
        void submit(delivery).catch((error) =>
          this.reportSessionSubmissionError(ingress, record.actor.actorId, error)
        );
      });
    } else if (target !== undefined && target.pendingTerminalSubmissions.count > 0) {
      void submit(target).catch((error) =>
        this.reportSessionSubmissionError(ingress, record.actor.actorId, error)
      );
    } else {
      await submit(target);
    }
    return 'infrastructure';
  }

  /**
   * Handles the replacement notice at the retired session owner.  This path
   * intentionally never calls validateActorFence(): the notice is authorized
   * by its transport source and exact retired session identity, not by a
   * local Actor registry entry.
   */
  private handleBoundSessionReplaced(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: ExactRetiredBindingCommand }>
  ): RawServicePumpResult {
    const authority = record.actorAuthority;
    if (!routingIdsEqual(authority.actor.nodeRid, ingress.sourceRoutingId)) {
      return 'protocolError';
    }
    const sourceGeneration = this.ingressSourceGeneration(ingress);
    if (sourceGeneration !== authority.targetNodeGeneration) {
      // A notice from a restarted authority is stale. It must not tear down a
      // session that belongs to the new lifecycle.
      return 'infrastructure';
    }
    const sessionOwner = this.localSessionOwner();
    if (sessionOwner === undefined) {
      traceSessionBindingControlDrop(
        this.dispatchErrors?.flow,
        ingress.sourceRoutingId,
        authority.actor.actorId,
        'boundSessionReplaced',
        'location_unavailable'
      );
      return 'infrastructure';
    }
    if (!sessionOwnerFenceMatches(sessionOwner, record.retiredSession)) {
      traceSessionBindingControlDrop(
        this.dispatchErrors?.flow,
        ingress.sourceRoutingId,
        authority.actor.actorId,
        'boundSessionReplaced',
        'stale_target'
      );
      return 'infrastructure';
    }
    const actor = authority.actor;
    const deliveryKey = actorKey(actor);
    const attempt = this.pendingSessionDeliveries
      .get(deliveryKey)
      ?.get(record.retiredSession.retiredBindingGeneration);
    const key = replacementNoticeKey(record);
    if (this.appliedReplacementNotices.has(key)) return 'infrastructure';
    const current = this.sessionDeliveries.get(deliveryKey);
    const retired = this.retiredSessionDeliveries.get(
      sessionDeliveryKey({
        actor,
        sessionRid: record.retiredSession.sessionRid,
        sessionOwnerNodeRid: this.nodeRid,
        sessionOwnerNodeGeneration: record.retiredSession.sessionOwnerNodeGeneration,
        sessionOwnerId: record.retiredSession.sessionOwnerId,
        bindingGeneration: record.retiredSession.retiredBindingGeneration
      })
    );
    const delivery =
      current !== undefined && exactRetiredDelivery(current.binding, record.retiredSession)
        ? current
        : retired !== undefined && exactRetiredDelivery(retired.binding, record.retiredSession)
          ? retired
          : undefined;
    if (
      attempt !== undefined &&
      exactRetiredDelivery(attempt.delivery.binding, record.retiredSession)
    ) {
      attempt.cancel();
    }
    if (delivery === undefined) return 'infrastructure';
    this.appliedReplacementNotices.add(key);
    if (delivery === current) {
      this.sessionDeliveries.delete(deliveryKey);
    }
    delivery.onBindingReplaced?.(actor.actorId, record.retiredSession, actor);
    if (retired !== undefined) {
      this.retiredSessionDeliveries.delete(sessionDeliveryKey(retired.binding));
    }
    return 'infrastructure';
  }

  private sendBoundSessionReplacement(
    previous: ServiceSessionBinding,
    actorAuthority: ServiceBoundSessionActorAuthority
  ): void {
    // Command 51 carries the retired binding's stored identity unchanged; a
    // binding without one has nothing to notify.
    if (
      previous.sessionOwnerNodeGeneration === undefined ||
      previous.sessionOwnerId === undefined ||
      previous.sessionOwnerLeaseGeneration === undefined
    ) {
      return;
    }
    const header = encodeBoundSessionReplacedHeader(actorAuthority, {
      sessionOwnerNodeRid: previous.sessionOwnerNodeRid,
      sessionOwnerNodeGeneration: previous.sessionOwnerNodeGeneration,
      sessionOwnerId: previous.sessionOwnerId,
      sessionOwnerLeaseGeneration: previous.sessionOwnerLeaseGeneration,
      sessionRid: previous.sessionRid,
      retiredBindingGeneration: previous.bindingGeneration
    });
    // The replacement notice is infrastructure. Submit it independently of
    // the completed bind and use local ingress for a local Session owner.
    const notice = routingIdsEqual(previous.sessionOwnerNodeRid, this.nodeRid)
      ? this.submitOneWay(this.nodeRid, [header])
      : this.raw.sendService(previous.sessionOwnerNodeRid, [header]);
    void notice.catch(() => {});
  }

  private enqueueSessionBindingTombstone(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionBind' }>
  ): void {
    if (record.binding.state !== 'tombstone') return;
    const actor = record.actor.actor;
    const current = this.registry.binding(actor);
    const sourceGeneration = this.ingressSourceGeneration(ingress);
    if (
      current === undefined ||
      current.bindingGeneration !== record.binding.retiredGeneration ||
      !routingIdsEqual(current.sessionRid, record.sessionRid) ||
      !routingIdsEqual(current.sessionOwnerNodeRid, ingress.sourceRoutingId) ||
      current.sessionOwnerNodeGeneration !== sourceGeneration
    ) {
      this.replyWire(
        ingress,
        record.correlation,
        RequestResult.Ok,
        ServiceWireFrameworkErrorCode.none
      );
      return;
    }
    const delivery = this.sessionDeliveries.get(actorKey(actor));
    const currentDelivery =
      delivery !== undefined && sameSessionBinding(delivery.binding, current)
        ? delivery
        : undefined;
    const accepted = this.enqueueSessionBindingRetirement(
      ingress,
      current,
      record.actor,
      (terminalResult, failureCode) => {
        if (terminalResult === RequestResult.Ok) {
          const turnCurrent = this.registry.binding(actor);
          if (turnCurrent !== undefined && sameSessionBinding(turnCurrent, current)) {
            this.registry.unbindSession(
              actor,
              current.bindingGeneration,
              current.sessionRid,
              current.sessionOwnerNodeRid
            );
          }
          if (
            currentDelivery !== undefined &&
            this.sessionDeliveries.get(actorKey(actor)) === currentDelivery
          ) {
            this.sessionDeliveries.delete(actorKey(actor));
          }
        }
        this.replyWire(ingress, record.correlation, terminalResult, failureCode);
        return true;
      }
    );
    if (!accepted) {
      const result = failure(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          `Actor '${actor.actorId}' no longer accepts session binding tombstones.`
        )
      );
      this.replyWire(ingress, record.correlation, result.terminalResult, result.failureCode);
    }
  }

  private enqueueSessionBindingRetirement(
    ingress: RawServiceIngressRecord,
    binding: ServiceSessionBinding,
    actorAuthority: ServiceBoundSessionActorAuthority,
    reply: (terminalResult: number, failureCode: number) => boolean
  ): boolean {
    const actor = binding.actor;
    const sessionOwner = requireSessionOwnerIdentity(binding);
    const applicationJob = requireApplicationJobOwner(ingress).takeInitial('infrastructure');
    const accepted = this.raw.mailbox.tryEnqueue({
      owner: `actor:${actor.actorId}\0${actor.generation}`,
      domain: 'infrastructure',
      parts: [],
      sourceRoutingId: binding.sessionOwnerNodeRid,
      stateful: {
        receiveKind: ReceiveKind.ActorBinding,
        operationKind: OperationKind.StreamUnbind,
        targetActor: actor,
        kindData: {
          kind: 'actorBinding',
          transition: 'tombstone',
          actor,
          actorNodeGeneration: actorAuthority.targetNodeGeneration,
          authorityOwnerGeneration: actorAuthority.authorityOwnerGeneration,
          ownerLeaseGeneration: actorAuthority.ownerLeaseGeneration,
          bindingGeneration: binding.bindingGeneration,
          sessionNodeRid: binding.sessionOwnerNodeRid as never,
          sessionRid: binding.sessionRid as never,
          sessionOwnerNodeGeneration: sessionOwner.nodeGeneration,
          sessionOwnerId: sessionOwner.ownerId,
          sessionOwnerLeaseGeneration: sessionOwner.leaseGeneration
        },
        reply
      } satisfies ServiceStatefulMailboxData,
      applicationJob
    });
    if (!accepted) applicationJob.close();
    return accepted;
  }

  private async deliverBoundSession(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionSend' }>,
    payloadFrame: Uint8Array | undefined
  ): Promise<RawServicePumpResult> {
    if (payloadFrame === undefined) return 'protocolError';
    const actor = record.actor.actor;
    const payload = serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame);
    const current = this.sessionDeliveries.get(actorKey(actor));
    const attempt =
      this.pendingSessionDeliveries.size === 0
        ? undefined
        : this.pendingSessionDelivery(actor, record.expectedBindingGeneration, current);
    if (attempt !== undefined) {
      this.deferSessionDelivery(attempt, (delivery) => {
        void this.submitBoundSessionPush(
          ingress.sourceRoutingId,
          actor.actorId,
          record.expectedBindingGeneration,
          payload,
          delivery,
          record.channel
        ).catch((error) => this.reportSessionSubmissionError(ingress, actor.actorId, error));
      });
      return 'application';
    }
    if (current !== undefined && current.pendingTerminalSubmissions.count > 0) {
      void this.submitBoundSessionPush(
        ingress.sourceRoutingId,
        actor.actorId,
        record.expectedBindingGeneration,
        payload,
        current,
        record.channel
      ).catch((error) => this.reportSessionSubmissionError(ingress, actor.actorId, error));
      return 'application';
    }
    try {
      const delivered = await this.submitBoundSessionPush(
        ingress.sourceRoutingId,
        actor.actorId,
        record.expectedBindingGeneration,
        payload,
        current,
        record.channel
      );
      return delivered ? 'application' : 'protocolError';
    } catch (error) {
      // Remote command 36 is one-way: its source transport admission has
      // already completed, so a later client delivery terminal is local to
      // this session owner. Local fast paths still preserve the typed result.
      if (
        !routingIdsEqual(ingress.sourceRoutingId, this.nodeRid) &&
        isZLinkBackendResultError(error) &&
        error.operation === 'submit'
      ) {
        return 'application';
      }
      throw error;
    }
  }

  // Session–Actor binding §5 and §8.1: the Session owner's delivery entry
  // decides whether the push names the current binding. Its FIFO rechecks
  // the same entry at submission time.
  private async submitBoundSessionPush(
    sourceRid: RawServiceIngressRecord['sourceRoutingId'],
    actorId: string,
    expectedBindingGeneration: bigint,
    payload: ServiceApplicationPayload,
    delivery: ServiceSessionDelivery | undefined,
    channel?: number
  ): Promise<boolean> {
    if (delivery?.binding.bindingGeneration === expectedBindingGeneration) {
      const submit = () =>
        this.submitBoundSessionPushNow(expectedBindingGeneration, payload, delivery, channel);
      if (channel !== undefined && this.closed) {
        throw new ZLinkBackendResultError('submit', SubmitResult.Terminated);
      }
      const delivered =
        channel === undefined
          ? await this.enqueueBoundSessionSubmission(delivery, submit, () => Promise.resolve(false))
          : await startOutsideStateLane(submit);
      if (delivered) {
        return true;
      }
    }
    this.traceRejectedBoundSessionSend(sourceRid, actorId, payload);
    return false;
  }

  private async submitBoundSessionPushNow(
    expectedBindingGeneration: bigint,
    payload: ServiceApplicationPayload,
    delivery: ServiceSessionDelivery,
    channel?: number
  ): Promise<boolean> {
    const current = this.sessionDeliveries.get(actorKey(delivery.binding.actor));
    if (current !== delivery || delivery.binding.bindingGeneration !== expectedBindingGeneration) {
      return false;
    }
    return delivery.deliver(delivery.binding.sessionRid, payload, channel);
  }

  private reportSessionSubmissionError(
    ingress: RawServiceIngressRecord,
    actorId: string,
    error: unknown
  ): void {
    traceSessionBindingControlDrop(
      this.dispatchErrors?.flow,
      ingress.sourceRoutingId,
      actorId,
      'boundSession',
      'location_unavailable',
      error
    );
  }

  private traceRejectedBoundSessionSend(
    sourceRid: RawServiceIngressRecord['sourceRoutingId'],
    actorId: string,
    payload: ServiceApplicationPayload
  ): void {
    const tracePoint = flowIfEnabled(this.dispatchErrors?.flow, ZLinkMessageFlowOutcome.Dropped);
    if (tracePoint === undefined) return;
    tracePoint.trace({
      outcome: ZLinkMessageFlowOutcome.Dropped,
      surface: ZLinkDispatchErrorSurface.StreamSession,
      messageKind: ZLinkDispatchMessageKind.Send,
      packetName: payload.packetName,
      ...(this.dispatchErrorMeshName === undefined ? {} : { meshName: this.dispatchErrorMeshName }),
      sourceRid,
      actorId,
      errorReason: ZLinkDispatchErrorReason.StaleTarget
    });
  }

  private prepareRequestSource(
    ingress: RawServiceIngressRecord,
    stateful: ServiceStatefulMailboxData,
    signal: AbortSignal,
    applicationJob?: ApplicationJobRecordLease
  ): boolean | Promise<boolean> {
    const spotSend = stateful.receiveKind === ReceiveKind.SpotSend;
    const actorSend = stateful.receiveKind === ReceiveKind.ActorSend;
    const oneWay = spotSend || actorSend;
    const reject = (error: unknown): false => {
      if (signal.aborted) return false;
      if (!(error instanceof ZLinkFrameworkException)) throw error;
      if (oneWay) {
        const reporter = this.dispatchErrors;
        if (reporter?.captureEnabled() === true) {
          reporter.report({
            surface: spotSend
              ? ZLinkDispatchErrorSurface.SpotRoute
              : ZLinkDispatchErrorSurface.SpotActor,
            messageKind: spotSend
              ? ZLinkDispatchMessageKind.Send
              : ZLinkDispatchMessageKind.ActorSend,
            reason:
              error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
                ? dispatchReasonFromError(error)
                : ZLinkDispatchErrorReason.StaleTarget,
            action: ZLinkDispatchErrorAction.Drop,
            meshName: this.dispatchErrorMeshName,
            sourceRid: ingress.sourceRoutingId,
            ...(spotSend
              ? { spotId: stateful.targetSpot?.spotId }
              : { actorId: stateful.targetActor?.actorId }),
            packetName: stateful.payloadDescriptor?.packetName,
            error
          });
        }
      } else if (stateful.reply !== undefined) {
        const result = failure(error);
        writeTerminalErrorReply(applicationJob, () =>
          stateful.reply!(result.terminalResult, result.failureCode)
        );
      }
      return false;
    };
    if (signal.aborted) return false;
    if (ingress.requestSource !== undefined) return true;
    const requestDeadlineMs =
      stateful.receiveKind === ReceiveKind.SpotRequest ? stateful.sourceReadDeadlineMs : undefined;
    const remainingMs =
      requestDeadlineMs === undefined
        ? this.defaultRequestTimeoutMs
        : Math.ceil(requestDeadlineMs - performance.now());
    if (requestDeadlineMs !== undefined && remainingMs <= 0) {
      return reject(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
          'Operation deadline exceeded.'
        )
      );
    }
    const readStop = new AbortController();
    try {
      const pending = this.acceptRequestSource(ingress, readStop.signal, !oneWay);
      if (pending === undefined) return true;
      const deadline = relativeOperationDeadline(remainingMs);
      const abortOnSignal = () => readStop.abort(signal.reason);
      const abortOnDeadline = () => readStop.abort(deadline.signal.reason);
      signal.addEventListener('abort', abortOnSignal, { once: true });
      if (deadline.signal.aborted) abortOnDeadline();
      else deadline.signal.addEventListener('abort', abortOnDeadline, { once: true });
      return awaitWithAbort(pending, readStop.signal)
        .then(
          () => true,
          (error: unknown) => {
            if (isAbortError(error) && deadline.signal.aborted)
              return reject(deadline.signal.reason);
            return reject(error);
          }
        )
        .finally(() => {
          signal.removeEventListener('abort', abortOnSignal);
          deadline.signal.removeEventListener('abort', abortOnDeadline);
          deadline.close();
        });
    } catch (error) {
      return reject(error);
    }
  }

  prepareDispatch(record: ServiceMailboxRecord, signal: AbortSignal): boolean | Promise<boolean> {
    return this.prepareRequestSource(
      record.ingress!,
      record.stateful as ServiceStatefulMailboxData,
      signal,
      record.applicationJob
    );
  }

  enqueueApplicationFrame(
    ingress: RawServiceIngressRecord,
    owner: string,
    payloadFrame: Buffer,
    stateful: ServiceStatefulMailboxData,
    onAccepted?: (applicationJob: ApplicationJobRecordLease) => void
  ): RawServicePumpResult {
    // Location runtime §5. Only new object work needs authority to enter the mailbox.
    if (
      stateful.receiveKind !== ReceiveKind.InstanceSpotActivation &&
      stateful.spotTargetAdmission === undefined &&
      (stateful.messageFollowOrigin?.hopCount ?? 0) === 0 &&
      this.objectIngressOpen?.() === false &&
      !this.isSessionDisconnect(stateful.receiveKind, payloadFrame)
    ) {
      return this.rejectObjectIngress(ingress, stateful.reply, stateful.targetActor?.actorId);
    }
    return this.enqueueFrame('application', ingress, owner, payloadFrame, stateful, onAccepted);
  }

  private enqueueLifecycleFrame(
    ingress: RawServiceIngressRecord,
    owner: string,
    payloadFrame: Buffer,
    stateful: ServiceStatefulMailboxData
  ): RawServicePumpResult {
    return this.enqueueFrame('infrastructure', ingress, owner, payloadFrame, stateful);
  }

  private isSessionDisconnect(kind: number, payload: Buffer): boolean {
    if (kind !== ReceiveKind.ActorSend && kind !== ReceiveKind.ActorRequest) return false;
    const header = decodeMultipartParts(payload, (part) => part)[0];
    return (
      decodeStreamHeader(header, false).name === ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET
    );
  }

  private rejectObjectIngress(
    ingress: RawServiceIngressRecord,
    reply?: ServiceStatefulMailboxData['reply'],
    actorId?: string,
    publish?: ServiceSpotPublishWire
  ): RawServicePumpResult {
    const error = createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
      'Framework admission is closed.'
    );
    if (this.dispatchErrors?.captureEnabled() === true) {
      this.dispatchErrors.report({
        surface: ZLinkDispatchErrorSurface.Node,
        messageKind:
          publish !== undefined
            ? ZLinkDispatchMessageKind.Publish
            : reply === undefined
              ? ZLinkDispatchMessageKind.Send
              : ZLinkDispatchMessageKind.Request,
        reason: ZLinkDispatchErrorReason.HandlerException,
        action:
          reply === undefined ? ZLinkDispatchErrorAction.Drop : ZLinkDispatchErrorAction.ReplyError,
        meshName: this.dispatchErrorMeshName,
        sourceRid: ingress.sourceRoutingId,
        actorId,
        topic: publish?.topic,
        channelName: publish?.channelName,
        error
      });
    }
    if (reply === undefined) return 'dropped';
    const result = failure(error);
    writeTerminalErrorReply(ingress.applicationJobOwner, () =>
      reply(result.terminalResult, result.failureCode)
    );
    return 'infrastructure';
  }

  private enqueueFrame(
    domain: 'application' | 'infrastructure',
    ingress: RawServiceIngressRecord,
    owner: string,
    payloadFrame: Buffer,
    stateful: ServiceStatefulMailboxData,
    onAccepted?: (applicationJob: ApplicationJobRecordLease) => void
  ): RawServicePumpResult {
    const applicationJob = requireApplicationJobOwner(ingress).takeInitial(domain);
    const payloadDescriptor = statefulIngressBody(ingress)
      .payloadDescriptor as ServiceStatefulMailboxData['payloadDescriptor'];
    const needsSourcePreparation =
      domain === 'application' &&
      stateful.spotTargetAdmission === undefined &&
      this.requestSourceAcceptance !== undefined &&
      (stateful.receiveKind === ReceiveKind.SpotSend ||
        stateful.receiveKind === ReceiveKind.SpotRequest ||
        stateful.receiveKind === ReceiveKind.ActorSend ||
        (stateful.receiveKind === ReceiveKind.ActorRequest &&
          (stateful.sourceBindingGeneration !== undefined ||
            stateful.sourceActor !== undefined ||
            !isDisconnectNotification(payloadDescriptor, payloadFrame))));
    const sourceReadDeadlineMs =
      needsSourcePreparation &&
      ingress.requestSource === undefined &&
      stateful.receiveKind === ReceiveKind.SpotRequest
        ? readSpotRequestDeadlineMonotonicMs(payloadDescriptor, payloadFrame)
        : undefined;
    const accepted = this.raw.mailbox.tryEnqueue({
      owner,
      domain,
      parts: [ingress.parts[0]!, payloadFrame],
      sourceRoutingId: stateful.activationRecord?.sourceNodeRid ?? ingress.sourceRoutingId,
      ingress,
      get requestSource() {
        return ingress.requestSource;
      },
      sourceRoute: ingress.sourceRoute,
      ...(ingress.reply === undefined ? {} : { reply: ingress.reply }),
      ...(ingress.requestSequence === undefined
        ? {}
        : { requestSequence: ingress.requestSequence }),
      ...(stateful.correlation === undefined ? {} : { correlation: stateful.correlation }),
      stateful: {
        ...stateful,
        payloadDescriptor,
        ...(sourceReadDeadlineMs === undefined ? {} : { sourceReadDeadlineMs })
      },
      sourcePreparationOwner: needsSourcePreparation ? this : undefined,
      applicationJob
    });
    if (accepted) {
      onAccepted?.(applicationJob);
      if (stateful.spotTargetAdmission === undefined) ingress.onAdmitted?.();
      return domain;
    }
    if (stateful.reply !== undefined) {
      const result = failure(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          `Mailbox owner '${owner}' no longer accepts work on this runtime.`
        )
      );
      writeTerminalErrorReply(applicationJob, () =>
        stateful.reply!(result.terminalResult, result.failureCode)
      );
      return 'infrastructure';
    }
    applicationJob.close();
    return 'protocolError';
  }

  private async enqueueLogicalMulticast(
    ingress: RawServiceIngressRecord,
    wire: ServiceSpotPublishWire
  ): Promise<void> {
    const applicationJobOwner = await this.raw.reserveLocalIngress(partsByteLength(ingress.parts));
    try {
      this.enqueueLogicalMulticastFrame(ingress, wire, applicationJobOwner);
    } finally {
      applicationJobOwner.close();
    }
  }

  /** Every target job retains the same received parts. */
  private enqueueLogicalMulticastFrame(
    ingress: RawServiceIngressRecord,
    wire: ServiceSpotPublishWire,
    applicationJobOwner: NonNullable<RawServiceIngressRecord['applicationJobOwner']>
  ): void {
    const targets = [...this.subscriptions.entries()]
      .filter(([, values]) =>
        [...values].some((value) => {
          const separator = value.indexOf('\0');
          return (
            value.slice(0, separator) === wire.channelName &&
            topicMatches(value.slice(separator + 1), wire.topic)
          );
        })
      )
      .map(([spotId]) => spotId)
      .sort();
    if (targets.length > 0 && this.objectIngressOpen?.() === false) {
      this.rejectObjectIngress(ingress, undefined, undefined, wire);
      return;
    }
    for (const spotId of targets) {
      const spot = this.registry.spot(spotId);
      if (spot === undefined) continue;
      const applicationJob = applicationJobOwner.acquire('application');
      if (!this.enqueueSpotPublish(spot, ingress, wire, applicationJob)) {
        this.mailboxDropHandler?.({ kind: 'spot_multicast', owner: spotId });
      }
    }
  }

  /** Queues a publish for its Spot, or for the relocation that sealed the Spot. */
  private enqueueSpotPublish(
    spot: ServiceSpotState,
    ingress: RawServiceIngressRecord,
    wire: ServiceSpotPublishWire,
    applicationJob: NonNullable<ServiceMailboxRecord['applicationJob']>
  ): boolean {
    const { spotId } = spot.ref;
    let publishTurn: AcceptedSpotPublish | undefined;
    if (spot.kind === 'user') {
      const bytes = partsByteLength(ingress.parts);
      const relocation = this.spotMessageFollow.get(spotKey(spot.ref));
      if (relocation !== undefined && relocation.target === undefined) {
        holdSpotMessage(relocation, { ingress, wire, bytes });
        applicationJob.close();
        return true;
      }
      let accepted = this.acceptedPublishes.get(spotId);
      if (accepted === undefined) this.acceptedPublishes.set(spotId, (accepted = new Set()));
      publishTurn = new AcceptedSpotPublish(accepted, ingress, wire, bytes);
    }
    const metadata = statefulIngressMetadata(ingress);
    const enqueued = this.raw.mailbox.tryEnqueue({
      owner: `spot:${spotId}`,
      domain: 'application',
      parts: ingress.parts,
      sourceRoutingId: ingress.sourceRoutingId,
      stateful: {
        receiveKind: ReceiveKind.SpotMulticast,
        operationKind: 0,
        sourceSpotId: wire.sourceSpotId,
        payloadDescriptor: statefulIngressBody(ingress)
          .payloadDescriptor as ServiceStatefulMailboxData['payloadDescriptor'],
        ...(metadata === undefined ? {} : { applicationMetadata: metadata }),
        channelName: wire.channelName,
        topic: wire.topic,
        targetSpot: spot.ref,
        publishTurn
      } satisfies ServiceStatefulMailboxData,
      applicationJob
    });
    if (!enqueued) {
      publishTurn?.take();
      applicationJob.close();
    }
    return enqueued;
  }

  private enqueueActorControl(
    spotId: string,
    control: ActorControlPayload,
    onTerminalCompletion?: () => void | Promise<void>
  ): void {
    let terminalAttempted = false;
    void (async () => {
      const applicationJobOwner = await this.raw.reserveLocalIngress(0);
      let accepted = false;
      try {
        const applicationJob = applicationJobOwner.takeInitial('infrastructure');
        accepted = this.raw.mailbox.tryEnqueue({
          owner: `spot:${spotId}`,
          domain: 'infrastructure',
          parts: [],
          sourceRoutingId: this.nodeRid,
          stateful: {
            receiveKind: ReceiveKind.SpotControl,
            operationKind: 0,
            targetSpot: this.registry.spot(spotId)?.ref,
            kindData: control,
            ...(onTerminalCompletion === undefined ? {} : { onTerminalCompletion })
          } satisfies ServiceStatefulMailboxData,
          applicationJob
        });
        if (!accepted) applicationJob.close();
      } finally {
        applicationJobOwner.close();
      }
      if (accepted) return;
      this.mailboxDropHandler?.({ kind: 'actor_control', owner: spotId });
      terminalAttempted = true;
      await onTerminalCompletion?.();
    })().catch(async () => {
      this.mailboxDropHandler?.({ kind: 'actor_control', owner: spotId });
      if (!terminalAttempted) {
        terminalAttempted = true;
        await onTerminalCompletion?.();
      }
    });
  }

  private enqueueActorBindingControl(
    ingress: Pick<RawServiceIngressRecord, 'applicationJobOwner'>,
    binding: ServiceSessionBinding,
    actorAuthority: ServiceBoundSessionActorAuthority,
    reply: NonNullable<ServiceStatefulMailboxData['reply']>,
    acceptedBinding: () => ServiceSessionBinding
  ): boolean {
    const actor = binding.actor;
    requireSessionOwnerIdentity(binding);
    const applicationJob = requireApplicationJobOwner(ingress).takeInitial('infrastructure');
    const accepted = this.raw.mailbox.tryEnqueue({
      owner: `actor:${actor.actorId}\0${actor.generation}`,
      domain: 'infrastructure',
      parts: [],
      sourceRoutingId: this.nodeRid,
      stateful: {
        receiveKind: ReceiveKind.ActorBinding,
        operationKind: 0,
        targetActor: actor,
        kindData: {
          kind: 'actorBinding',
          transition: 'active',
          actor,
          actorNodeGeneration: actorAuthority.targetNodeGeneration,
          authorityOwnerGeneration: actorAuthority.authorityOwnerGeneration,
          ownerLeaseGeneration: actorAuthority.ownerLeaseGeneration,
          // The Host reads only Session identity fields before `reply` installs the
          // binding; installation keeps that identity. Generation and owner fields
          // are read after `reply`, so they always come from the accepted binding.
          get bindingGeneration() {
            return acceptedBinding().bindingGeneration;
          },
          get sessionNodeRid() {
            return acceptedBinding().sessionOwnerNodeRid as never;
          },
          get sessionRid() {
            return acceptedBinding().sessionRid as never;
          },
          get sessionOwnerNodeGeneration() {
            return acceptedBinding().sessionOwnerNodeGeneration!;
          },
          get sessionOwnerId() {
            return acceptedBinding().sessionOwnerId!;
          },
          get sessionOwnerLeaseGeneration() {
            return acceptedBinding().sessionOwnerLeaseGeneration!;
          }
        },
        reply
      } satisfies ServiceStatefulMailboxData,
      applicationJob
    });
    if (!accepted) {
      applicationJob.close();
      this.mailboxDropHandler?.({ kind: 'actor_binding', owner: actor.actorId });
    }
    return accepted;
  }

  private boundRequestAcknowledgment(
    ingress: RawServiceIngressRecord,
    record: ServiceActorMessage
  ) {
    if (
      record.boundSession === undefined ||
      record.correlation === undefined ||
      routingIdsEqual(ingress.sourceRoutingId, this.nodeRid)
    ) {
      return undefined;
    }
    const correlation = record.correlation;
    return {
      acknowledgeBoundRequest: () => {
        if (this.closed) return;
        this.replyWire(
          ingress,
          correlation,
          RequestResult.Ok,
          ServiceWireFrameworkErrorCode.none,
          undefined,
          { kind: 'boundSessionReplied' }
        );
      }
    };
  }

  /** @internal */
  actorReplyPort(
    ingress: RawServiceIngressRecord,
    record: ServiceActorMessage
  ): NonNullable<ServiceStatefulMailboxData['reply']> {
    const reply = this.replyPort(ingress, record.correlation);
    const source = record.boundSession;
    if (source === undefined) return reply;
    const binding = this.registry.binding(record.target.actor);
    if (
      binding === undefined ||
      binding.bindingGeneration !== source.bindingGeneration ||
      !routingIdsEqual(binding.sessionRid, source.sessionRid)
    ) {
      throw new ServiceStaleGenerationError('binding', record.target.actor.actorId);
    }
    if (routingIdsEqual(binding.sessionOwnerNodeRid, this.nodeRid)) return reply;
    return (terminalResult, failureCode, payload, tail) => {
      if (tail?.kind === 'boundSessionReplied') {
        return reply(terminalResult, failureCode, payload, tail);
      }
      const header = encodeBoundSessionReplyHeader(
        record.operation,
        source,
        terminalResult,
        failureCode,
        payload
      );
      const parts =
        payload === undefined ? [header] : [header, Buffer.from(payloadView(payload.payload))];
      const admission = this.sessionOrder.submit(binding, () =>
        this.submitOneWay(binding.sessionOwnerNodeRid, parts, binding.sessionOwnerNodeGeneration)
      );
      const finish = (status: number) => {
        if (this.closed) return;
        if (status === SubmitResult.Ok) {
          reply(RequestResult.Ok, ServiceWireFrameworkErrorCode.none, undefined, {
            kind: 'boundSessionReplied'
          });
        } else {
          const unavailable = internalFrameworkWireReply(
            ZLinkFrameworkInternalErrorKind.RouteNotConnected
          );
          reply(unavailable.terminalResult, unavailable.failureCode);
        }
      };
      void admission
        .then(finish, () => finish(SubmitResult.NotConnected))
        .catch((error: unknown) =>
          this.reportSessionSubmissionError(ingress, record.target.actor.actorId, error)
        );
      return true;
    };
  }

  private replyPort(
    ingress: RawServiceIngressRecord,
    correlation: bigint | undefined
  ): NonNullable<ServiceStatefulMailboxData['reply']> {
    if (correlation === undefined)
      throw new ServiceWireProtocolError('Request correlation is missing.');
    return (terminalResult, failureCode, payload, tail) => {
      this.replyWire(ingress, correlation, terminalResult, failureCode, payload, tail);
      return true;
    };
  }

  private replyWire(
    ingress: RawServiceIngressRecord,
    correlation: bigint,
    terminalResult: number,
    failureCode: number,
    payload?: ServiceApplicationPayload,
    tail?: ServiceStatefulReplyTail
  ): void {
    const parts = [
      encodeStatefulReply(correlation, terminalResult, failureCode, tail, payload),
      ...(payload === undefined ? [] : [payloadView(payload.payload)])
    ];
    this.raw.replyService(ingress, parts);
  }

  /** Nobody awaits the work that answers here, so a reply that cannot be sent is reported. */
  private replyFailure(
    ingress: RawServiceIngressRecord,
    correlation: bigint | undefined,
    error: unknown,
    localReply?: ServiceStatefulMailboxData['reply']
  ): void {
    // §7: target owner lease or lifecycle ended after submitting an unconfirmed settlement write.
    if (isTargetOutcomeUnconfirmedError(error)) return;
    const result = failure(error);
    try {
      if (localReply !== undefined) {
        writeTerminalErrorReply(ingress.applicationJobOwner, () =>
          localReply(result.terminalResult, result.failureCode)
        );
      } else if (
        // The closed connection already ended the request of its sender.
        !this.closed &&
        ingress.requestSequence !== undefined &&
        correlation !== undefined
      ) {
        writeTerminalErrorReply(ingress.applicationJobOwner, () =>
          this.replyWire(ingress, correlation, result.terminalResult, result.failureCode)
        );
      }
    } catch (replyError) {
      this.reportRelocationAdmissionError(ingress, replyError);
    }
  }

  private handleUserSpotOperation(
    ingress: RawServiceIngressRecord,
    record: ServiceUserSpotCreateRecord | ServiceUserSpotCloseRecord | ServiceActorCreateRecord,
    payloadFrame?: Buffer
  ): RawServicePumpResult {
    if (
      ingress.requestSequence === undefined ||
      !routingIdsEqual(record.sourceNodeRid, ingress.sourceRoutingId) ||
      record.sourceNodeGeneration !== this.ingressSourceGeneration(ingress)
    ) {
      return 'protocolError';
    }
    const target = record.kind === 'userSpotClose' ? record.target : record;
    if (
      !routingIdsEqual(target.targetNodeRid, this.nodeRid) ||
      target.targetNodeGeneration !== this.nodeGeneration
    ) {
      const mismatch = internalFrameworkWireReply(
        record.kind === 'userSpotClose'
          ? ZLinkFrameworkInternalErrorKind.SpotMoving
          : ZLinkFrameworkInternalErrorKind.RouteNotConnected
      );
      writeTerminalErrorReply(ingress.applicationJobOwner, () =>
        this.replyWire(ingress, record.correlation, mismatch.terminalResult, mismatch.failureCode)
      );
      return 'infrastructure';
    }
    const requestPayload =
      record.kind === 'userSpotClose'
        ? undefined
        : serviceApplicationPayload(statefulIngressBody(ingress), payloadFrame ?? Buffer.alloc(0));
    const operationKey = [
      record.sourceNodeRid,
      record.sourceNodeGeneration,
      record.operation.high,
      record.operation.low
    ].join('\0');
    const encodedRequest = userSpotOperationFingerprint(record);
    let admitted = this.admittedUserSpotOperations.get(operationKey);
    if (admitted?.settled === true && operationReplayExpired(admitted.replayExpiresAtMs)) {
      this.admittedUserSpotOperations.delete(operationKey);
      admitted = undefined;
    }
    if (admitted !== undefined && admitted.request !== encodedRequest) {
      return 'protocolError';
    }
    if (admitted === undefined) {
      if (record.deadlineUnixMs < BigInt(Date.now())) {
        writeTerminalErrorReply(ingress.applicationJobOwner, () =>
          this.replyWire(
            ingress,
            record.correlation,
            RequestResult.TimedOut,
            ServiceWireFrameworkErrorCode.none
          )
        );
        return 'infrastructure';
      }
      if (this.admittedUserSpotOperations.size >= USER_SPOT_OPERATION_CAPACITY) {
        this.releaseExpiredUserSpotOperations();
      }
      if (this.admittedUserSpotOperations.size >= USER_SPOT_OPERATION_CAPACITY) {
        writeTerminalErrorReply(ingress.applicationJobOwner, () =>
          this.replyWire(
            ingress,
            record.correlation,
            RequestResult.Busy,
            ServiceWireFrameworkErrorCode.none
          )
        );
        return 'infrastructure';
      }
      const replayExpiresAtMs =
        performance.now() +
        Number(record.deadlineUnixMs - BigInt(Date.now())) +
        USER_SPOT_OPERATION_REPLAY_RETENTION_MS;
      const handler = this.userSpotOperationHandler;
      const result =
        handler === undefined
          ? Promise.resolve(
              internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.InvalidOperation)
            )
          : this.executeUserSpotOperation(handler, record, requestPayload);
      const retainReplayAfterSettle = record.kind === 'userSpotClose';
      admitted = {
        request: encodedRequest,
        replayExpiresAtMs,
        result,
        settled: false
      };
      this.admittedUserSpotOperations.set(operationKey, admitted);
      void result
        .finally(() => {
          const current = this.admittedUserSpotOperations.get(operationKey);
          if (current?.result !== result) return;
          if (retainReplayAfterSettle) {
            current.settled = true;
          } else {
            this.admittedUserSpotOperations.delete(operationKey);
          }
        })
        .catch(() => undefined);
    }
    void admitted.result
      .then((result) => {
        if (this.closed) return;
        this.replyWire(
          ingress,
          record.correlation,
          result.terminalResult,
          result.failureCode,
          result.payload,
          result.tail
        );
      })
      .catch((error) => {
        this.replyFailure(ingress, record.correlation, error);
      });
    return 'infrastructure';
  }

  private releaseExpiredUserSpotOperations(): void {
    for (const [key, operation] of this.admittedUserSpotOperations) {
      if (operation.settled && operationReplayExpired(operation.replayExpiresAtMs)) {
        this.admittedUserSpotOperations.delete(key);
      }
    }
  }

  private async executeUserSpotOperation(
    handler: ServiceUserSpotOperationHandler,
    record: ServiceUserSpotCreateRecord | ServiceUserSpotCloseRecord | ServiceActorCreateRecord,
    requestPayload?: ServiceApplicationPayload
  ): Promise<ServiceUserSpotOperationResult> {
    const deadline = operationDeadline(record.deadlineUnixMs);
    const creationSignal =
      record.kind === 'userSpotClose'
        ? deadline.signal
        : AbortSignal.any([deadline.signal, this.creationShutdown.signal]);
    try {
      const result: ServiceUserSpotOperationResult =
        record.kind === userSpotCreateCommand
          ? await handler.create(record, requestPayload!, creationSignal)
          : record.kind === 'userSpotClose'
            ? await handler.close(record, deadline.signal)
            : ((await handler.createActor?.(record, requestPayload!, creationSignal)) ??
              internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.InvalidOperation));
      if (
        result.terminalResult === RequestResult.Ok &&
        (result.tail === undefined || result.tail.kind !== record.kind)
      ) {
        throw new ServiceWireProtocolError('User Spot success result omits its operation tail.');
      }
      return result;
    } catch (error) {
      if (isTargetOutcomeUnconfirmedError(error)) throw error;
      const failed = failure(error);
      return failed;
    } finally {
      deadline.close();
    }
  }

  private async requestUserSpotOperation(
    targetNodeRid: string,
    parts: readonly Buffer[],
    correlation: bigint,
    operationKind: 'userSpotCreate' | 'userSpotClose' | 'actorCreate',
    timeoutMs: number,
    targetNodeGeneration: bigint
  ): Promise<ServiceUserSpotOperationResult> {
    const deadlineMs = performance.now() + Math.max(1, timeoutMs);
    const pending = this.operations.register(
      Math.max(1, timeoutMs),
      'registry',
      undefined,
      deadlineMs
    );
    const completed = (replyParts: readonly Buffer[]) => {
      try {
        const decoded = decodeStatefulReply(replyParts, correlation, operationKind, targetNodeRid);
        const value: ServiceUserSpotOperationResult = {
          terminalResult: decoded.terminalResult,
          failureCode: decoded.failureCode,
          ...(decoded.tail === undefined ? {} : { tail: decoded.tail as never }),
          ...(decoded.payload === undefined ? {} : { payload: decoded.payload })
        };
        pending.complete(value);
      } catch (error) {
        pending.fail(translateWireReplyDecodeError(error));
      }
    };
    const failed = (error: unknown) => {
      pending.fail(error);
    };
    void this.requestDurableOperation(
      targetNodeRid,
      parts,
      correlation,
      operationKind,
      pending,
      targetNodeGeneration
    ).then(completed, failed);
    return pending.promise;
  }

  private async requestDurableOperation(
    targetNodeRid: string,
    parts: readonly Buffer[] | (() => readonly Buffer[]),
    correlation: bigint,
    operationKind: 'userSpotCreate' | 'userSpotClose' | 'actorCreate' | 'streamBind' | 'actorJoin',
    pending: PendingOperation<unknown>,
    targetNodeGeneration: bigint | undefined | (() => bigint | undefined)
  ): Promise<readonly Buffer[]> {
    this.requireOpen();
    if (routingIdsEqual(targetNodeRid, this.nodeRid)) {
      return this.requestLocalInfrastructure(
        typeof parts === 'function' ? parts() : parts,
        correlation,
        pending
      );
    }
    return requestDurableService(
      this.raw,
      targetNodeRid,
      parts,
      pending,
      operationKind,
      undefined,
      undefined,
      undefined,
      targetNodeGeneration
    );
  }

  private requestLocalInfrastructure(
    requestParts: readonly Buffer[],
    requestSequence: bigint,
    pending: PendingOperation<unknown>
  ): Promise<readonly Buffer[]> {
    return new Promise((resolve, reject) => {
      const finish: NonNullable<ServiceMailboxRecord['reply']> = (parts) => {
        try {
          resolve(
            parts.map((part) => {
              if (part instanceof Uint8Array || typeof part === 'string') {
                return Buffer.from(part);
              }
              return Buffer.from(part.data());
            })
          );
        } catch (error) {
          reject(error);
        } finally {
          for (const part of parts) {
            if (!(part instanceof Uint8Array) && typeof part !== 'string') {
              part.close();
            }
          }
        }
      };
      void (async () => {
        const totalBytes = requestParts.reduce((sum, part) => sum + part.byteLength, 0);
        const applicationJobOwner = await this.raw.reserveLocalIngress(totalBytes);
        try {
          if (!pending.isPending()) {
            await pending.promise;
            throw new OperationCancelledError(pending.id, 'Request is already terminal.');
          }
          const result = await this.ingress({
            ...decodeRouteMeshIngress(requestParts, true),
            sourceRoutingId: this.nodeRid,
            requestSequence,
            reply: finish,
            parts: [...requestParts],
            applicationJobOwner
          });
          if (result !== 'infrastructure') {
            throw new ServiceWireProtocolError(
              `Local infrastructure request was rejected as '${result ?? 'unsupported'}'.`
            );
          }
        } finally {
          applicationJobOwner.close();
        }
      })().catch(reject);
    });
  }

  private async submitOneWay(
    targetNodeRid: string,
    parts: readonly (Uint8Array | RecordPayloadWriter)[],
    targetNodeGeneration?: bigint
  ): Promise<number> {
    this.requireOpen();
    if (routingIdsEqual(targetNodeRid, this.nodeRid)) {
      const localParts = copyRetainedServiceFrames(parts);
      const applicationJobOwner = await this.raw.reserveLocalIngress(partsByteLength(localParts));
      if (captureZLinkExecutionTurn() !== undefined) {
        //  The sender is inside a Spot serial turn. Running ingress inline
        //  would inherit that turn, so a send to an object of the same
        //  serial owner nests a turn and is rejected with "cannot
        //  implicitly execute another turn for the same owner". A one-way
        //  submit completes at admission, exactly like the remote path
        //  (sendApplication returns once the transport accepts the frame), so
        //  run the ingress detached like a frame arriving on the receive
        //  pump (spec 26 §2.1 `sent` boundary; spec 33 pre-handler flow).
        void ServiceStatefulRuntime.detachedIngressScope(async () => {
          try {
            await this.ingress({
              ...decodeRouteMeshIngress(localParts, false),
              sourceRoutingId: this.nodeRid,
              sourceNodeGeneration: this.nodeGeneration,
              parts: localParts,
              applicationJobOwner
            });
          } catch {
            //  Dispatch failures already produced their
            //  zlink.dispatch_error record; a one-way submit has no caller
            //  completion to fail, matching the remote pump's handling.
          } finally {
            applicationJobOwner.close();
          }
        });
        return SubmitResult.Ok;
      }
      try {
        const result = await this.ingress({
          ...decodeRouteMeshIngress(localParts, false),
          sourceRoutingId: this.nodeRid,
          sourceNodeGeneration: this.nodeGeneration,
          parts: localParts,
          applicationJobOwner
        });
        return result === 'application' || result === 'infrastructure'
          ? SubmitResult.Ok
          : SubmitResult.InvalidState;
      } catch (error) {
        return localSubmitFailure(error);
      } finally {
        applicationJobOwner.close();
      }
    }
    return (await this.raw.sendApplication(targetNodeRid, parts, targetNodeGeneration))
      ? SubmitResult.Ok
      : SubmitResult.NotConnected;
  }

  private submitRequest(
    pending: ServiceStatefulPendingOperation,
    targetNodeRid: string,
    targetNodeGeneration: bigint | undefined,
    parts: readonly Buffer[],
    timeoutMs: number,
    operationKind:
      | 'spotRequest'
      | 'actorRequest'
      | 'actorJoin'
      | 'streamBind'
      | 'streamUnbind'
      | 'instanceSpotRequest',
    actor?: ServiceActorRef,
    onAdmitted?: () => void,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>,
    preSubmitAbortSignal?: AbortSignal
  ): void {
    if (routingIdsEqual(targetNodeRid, this.nodeRid)) {
      parts = copyRetainedServiceFrames(parts);
      const deadlineUnixMs = BigInt(Date.now() + Math.max(0, timeoutMs));
      void (async () => {
        const applicationJobOwner = await this.raw.reserveLocalIngress(
          partsByteLength(parts),
          pending.signal
        );
        try {
          if (!pending.isPending()) return;
          const localIngress: RawServiceIngressRecord = {
            ...decodeRouteMeshIngress(parts, true),
            sourceRoutingId: this.nodeRid,
            requestSequence: pending.id,
            onAdmitted,
            parts,
            applicationJobOwner
          };
          await this.submitLocalRequest(
            localIngress,
            pending,
            operationKind,
            actor,
            deadlineUnixMs,
            receiver
          );
        } catch (error) {
          receiver === undefined
            ? pending.reply(failure(error))
            : receiver.operationFailed(pending.id, error, undefined);
        } finally {
          applicationJobOwner.close();
        }
      })().catch((error) =>
        receiver === undefined
          ? pending.reply(failure(error))
          : receiver.operationFailed(pending.id, error, undefined)
      );
      return;
    }
    if (receiver !== undefined) {
      const completion = {
        operationCompleted: (_id: bigint, reply: readonly Buffer[]) =>
          this.completeRemoteReply(pending, targetNodeRid, operationKind, actor, reply, receiver),
        operationFailed: (_id: bigint, error: unknown) =>
          receiver.operationFailed(pending.id, error, undefined)
      };
      if (this.raw.isPeerRouteReady(targetNodeRid, targetNodeGeneration) === true) {
        this.raw.requestService(targetNodeRid, parts, timeoutMs, onAdmitted, pending, completion);
        return;
      }
      admitServiceRequest(
        this.raw,
        targetNodeRid,
        pending,
        (remaining, finished) => {
          this.raw.requestService(targetNodeRid, parts, remaining, onAdmitted, pending, {
            operationCompleted: (id, reply) => {
              finished();
              completion.operationCompleted(id, reply);
            },
            operationFailed: (id, error) => {
              finished();
              completion.operationFailed(id, error);
            }
          });
        },
        (error) => completion.operationFailed(pending.id, error),
        operationKind,
        targetNodeGeneration,
        preSubmitAbortSignal
      );
      return;
    }
    const reply =
      this.raw.isPeerRouteReady(targetNodeRid, targetNodeGeneration) === true
        ? this.raw.requestService(targetNodeRid, parts, timeoutMs, onAdmitted, pending)
        : requestDurableService(
            this.raw,
            targetNodeRid,
            parts,
            pending,
            operationKind,
            undefined,
            undefined,
            onAdmitted,
            targetNodeGeneration,
            preSubmitAbortSignal
          );
    void reply.then(
      (reply) => this.completeRemoteReply(pending, targetNodeRid, operationKind, actor, reply),
      (error) => pending.replyFailure(error)
    );
  }

  private submitActorJoin(
    pending: ServiceStatefulPendingOperation,
    actor: ServiceActorRef,
    targetNodeRid: string,
    target: ServiceSpotRouteFence | undefined | (() => ServiceSpotRouteFence | undefined),
    payload: ServiceApplicationPayload | undefined,
    deadlineMs: number,
    entry: boolean,
    canonical?: ServiceCanonicalActorJoinCandidate
  ): void {
    const actorRoute =
      canonical === undefined
        ? this.tryActorFence(actor)
        : this.acceptCanonicalActorFence(actor, canonical.actorFence);
    if (target === undefined || actorRoute === undefined) {
      pending.reply(internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale));
      return;
    }
    if (canonical !== undefined) {
      this.canonicalActorJoinHandoffs.set(
        pending.id,
        canonicalActorJoinHandoffId({
          sourceActorNodeRid: routingIdBytes(actor.nodeRid as never),
          actorId: actor.actorId,
          actorGeneration: actor.generation,
          sourceActorNodeGeneration: actorRoute.targetNodeGeneration,
          correlation: pending.id
        })
      );
    }
    const resolveTarget = typeof target === 'function' ? target : () => target;
    const initialTarget = resolveTarget();
    const retainedPayload =
      initialTarget === undefined && payload !== undefined
        ? { ...payload, payload: copyPayloadBytes(payload.payload) }
        : payload;
    const encode = () => {
      const target = initialTarget ?? resolveTarget();
      if (target === undefined)
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          'Entry Spot descriptor is unavailable.'
        );
      return encodeActorJoin(pending.id, actorRoute, entry, target, retainedPayload);
    };
    let parts: readonly Buffer[] | (() => readonly Buffer[]);
    try {
      parts = initialTarget === undefined ? encode : encode();
    } catch (error) {
      this.canonicalActorJoinHandoffs.delete(pending.id);
      pending.replyFailure(error);
      return;
    }
    if (routingIdsEqual(targetNodeRid, this.nodeRid)) {
      try {
        this.submitRequest(
          pending,
          targetNodeRid,
          initialTarget!.targetNodeGeneration,
          typeof parts === 'function' ? parts() : parts,
          Math.max(0, Math.ceil(deadlineMs - performance.now())),
          'actorJoin',
          actor
        );
      } catch (error) {
        this.canonicalActorJoinHandoffs.delete(pending.id);
        pending.replyFailure(error);
      }
      return;
    }
    void this.requestDurableOperation(
      targetNodeRid,
      parts,
      pending.id,
      'actorJoin',
      pending,
      initialTarget?.targetNodeGeneration ??
        (typeof target === 'function' ? () => resolveTarget()?.targetNodeGeneration : undefined)
    ).then(
      (reply) => this.completeRemoteReply(pending, targetNodeRid, 'actorJoin', actor, reply),
      (error) => {
        this.canonicalActorJoinHandoffs.delete(pending.id);
        pending.replyFailure(error);
      }
    );
  }

  async submitLocalRequest(
    ingress: RawServiceIngressRecord,
    pending: ServiceStatefulPendingOperation,
    operationKind:
      | 'spotRequest'
      | 'actorRequest'
      | 'actorJoin'
      | 'streamBind'
      | 'streamUnbind'
      | 'instanceSpotRequest',
    actor?: ServiceActorRef,
    deadlineUnixMs?: bigint,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): Promise<void> {
    const decoded = decodeStatefulHeader(ingress.wire);
    const payloadFrame = ingress.parts.at(1);
    const localReply: ServiceStatefulMailboxData['reply'] = (
      terminalResult,
      failureCode,
      replyPayload,
      tail
    ) => {
      const result = this.resultFromReply(
        terminalResult,
        failureCode,
        replyPayload,
        tail,
        this.nodeRid,
        actor
      );
      if (receiver === undefined) return pending.reply(result);
      receiver.operationCompleted(pending.id, result, undefined);
      return true;
    };
    if (decoded.kind === 'spotRequest') {
      this.enqueueDirectSpotMessage(ingress, decoded, payloadFrame!, localReply, pending.signal);
      return;
    }
    if (decoded.kind === 'actorRequest') {
      const budget = actorRequestBudget(decoded.deadlineUnixMs);
      const current =
        decoded.boundSession === undefined
          ? this.validateActorMessageFence(
              decoded.target,
              ingress,
              decoded,
              payloadFrame,
              localReply,
              pending.signal
            )
          : this.validateActorFence(decoded.target);
      if (current === undefined) return;
      this.enqueueApplicationFrame(
        ingress,
        `actor:${current.ref.actorId}\0${current.ref.generation}`,
        payloadFrame!,
        {
          receiveKind: ReceiveKind.ActorRequest,
          operationKind: OperationKind.ActorRequest,
          correlation: decoded.correlation,
          targetActor: current.ref,
          messageFollowOrigin: {
            get requestSource() {
              return ingress.requestSource;
            },
            target: decoded.target,
            sourceNodeRid: ingress.sourceRoutingId,
            originalOperation: decoded.operation,
            ...budget,
            hopCount: decoded.messageFollowHopCount,
            boundSession: decoded.boundSession,
            originalReplyRouteId: decoded.correlation ?? 0n
          },
          ...(decoded.sourceActor === undefined
            ? {}
            : { sourceActor: { ...decoded.sourceActor, nodeRid: ingress.sourceRoutingId } }),
          ...(decoded.boundSession === undefined
            ? {}
            : { sourceBindingGeneration: decoded.boundSession.bindingGeneration }),
          reply: localReply
        }
      );
      return;
    }
    if (decoded.kind === 'actorJoin') {
      this.validateSpotFence(decoded.target);
      const previous = this.registry.actor(decoded.actor.actor.actorId);
      const targetSpotKind = this.registry.spot(decoded.target.spot.spotId)?.kind;
      let actorJoinReplyAccepted = false;
      let completeOnJoinDispatchTerminal: (() => void) | undefined;
      const control: ActorControlPayload = {
        kind: 'actorControl',
        lifecycleKind: ActorLifecycleKind.Joined,
        previousActor: previous?.ref ?? decoded.actor.actor,
        currentActor: decoded.actor.actor,
        previousSpotId: previous?.spot.spotId ?? null,
        currentSpotId: decoded.target.spot.spotId,
        previousSpotGeneration: previous?.spot.generation ?? 0n,
        currentSpotGeneration: decoded.target.spot.generation,
        previousMembershipEpoch: previous?.membershipEpoch ?? 0n,
        currentMembershipEpoch: (previous?.membershipEpoch ?? 0n) + 1n,
        resultCode: 0
      };
      this.enqueueLifecycleFrame(
        ingress,
        `spot:${decoded.target.spot.spotId}`,
        payloadFrame ?? payloadView(emptyPayload().payload),
        {
          receiveKind: ReceiveKind.SpotControl,
          operationKind: OperationKind.ActorJoin,
          correlation: decoded.correlation,
          targetSpot: decoded.target.spot,
          targetActor: decoded.actor.actor,
          kindData: control,
          ...(payloadFrame === undefined
            ? {}
            : {
                canonicalApplicationPayload: serviceApplicationPayload(
                  statefulIngressBody(ingress),
                  payloadFrame
                )
              }),
          isPending: () => pending.isPending(),
          ...(deadlineUnixMs === undefined ? {} : { deadlineUnixMs }),
          onTerminalCompletion: () => completeOnJoinDispatchTerminal?.(),
          reply: (terminalResult, failureCode, replyPayload, tail) => {
            if (actorJoinReplyAccepted) return false;
            const acceptedJoin =
              terminalResult === RequestResult.Ok &&
              tail?.kind === 'actorJoin' &&
              tail.joinResult === 0;
            if (acceptedJoin && pending.isPending()) {
              // Commit membership now, but keep the source operation behind
              // target OnJoinedActor. Entry finishes on this record; User
              // Spot lifecycle finishes on the Joined control below.
              actorJoinReplyAccepted = true;
              let completed = false;
              const completeReply = (): void => {
                if (completed) return;
                completed = true;
                localReply(terminalResult, failureCode, replyPayload, tail);
              };
              this.commitJoinedActor(
                decoded.actor.actor,
                decoded.target.spot,
                control.currentMembershipEpoch,
                targetSpotKind === 'user' ? completeReply : undefined
              );
              if (targetSpotKind === 'entry') {
                completeOnJoinDispatchTerminal = completeReply;
              } else if (targetSpotKind !== 'user') {
                completeReply();
              }
              return true;
            }
            const acceptedReply = localReply(terminalResult, failureCode, replyPayload, tail);
            if (acceptedReply) actorJoinReplyAccepted = true;
            return acceptedReply;
          }
        }
      );
      return;
    }
    if (decoded.kind === 'boundSessionBind') {
      try {
        const current = this.validateActorFence(decoded.actor);
        if (decoded.binding.state === 'active') {
          const sessionOwner = await this.sessionOwnerOf(this.nodeRid, this.nodeGeneration);
          this.registry.installSessionBinding(
            sessionBindingFromWire(
              current.ref,
              decoded.sessionRid,
              sessionOwner.nodeRid,
              decoded.binding.generation,
              current.membershipEpoch,
              sessionOwner.nodeGeneration,
              sessionOwner.ownerId,
              sessionOwner.leaseGeneration
            )
          );
        } else {
          this.registry.unbindSession(
            current.ref,
            decoded.binding.retiredGeneration,
            decoded.sessionRid,
            this.nodeRid
          );
        }
        pending.reply({
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none
        });
      } catch (error) {
        pending.reply(failure(error));
      }
      return;
    }
    if (decoded.kind === 'instanceSpot') {
      this.enqueueInstanceSpot(
        ingress,
        decoded,
        payloadFrame!,
        statefulIngressMetadata(ingress),
        localReply
      );
      return;
    }
    pending.reply({
      terminalResult: RequestResult.ProtocolError,
      failureCode: ServiceWireFrameworkErrorCode.none
    });
    void operationKind;
  }

  completeRemoteReply(
    pending: Pick<ServiceStatefulPendingOperation, 'id' | 'reply' | 'replyFailure'>,
    targetNodeRid: string,
    operationKind:
      | 'spotRequest'
      | 'actorRequest'
      | 'actorJoin'
      | 'streamBind'
      | 'streamUnbind'
      | 'boundSessionClose'
      | 'instanceSpotRequest',
    actor: ServiceActorRef | undefined,
    reply: readonly Buffer[],
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): void {
    const canonicalActorJoinHandoffId =
      operationKind === 'actorJoin' ? this.canonicalActorJoinHandoffs.get(pending.id) : undefined;
    try {
      const decoded = decodeStatefulReply(reply, pending.id, operationKind, targetNodeRid);
      if (operationKind === 'actorRequest' && !this.operations.isPending(pending.id)) return;
      if (decoded.tail?.kind === 'boundSessionReplied') {
        const operation = this.operations.context(pending.id);
        if (operation === undefined) return;
        if (this.boundRequests.get(operationKey(operation))?.id === pending.id) return;
        if (this.forwardedBoundRequests.delete(pending.id)) {
          const accepted = {
            terminalResult: RequestResult.Ok,
            failureCode: ServiceWireFrameworkErrorCode.none
          };
          if (receiver === undefined) pending.reply(accepted);
          else receiver.operationCompleted(pending.id, accepted, undefined);
          return;
        }
        throw new ServiceWireProtocolError('Unbound Actor request received a binding tail.');
      }
      const result = this.resultFromReply(
        decoded.terminalResult,
        decoded.failureCode,
        decoded.payload,
        decoded.tail,
        targetNodeRid,
        actor,
        canonicalActorJoinHandoffId
      );
      if (receiver === undefined) pending.reply(result);
      else receiver.operationCompleted(pending.id, result, undefined);
    } catch (error) {
      //  Spec 32-framework-error-model:58-60, 91-92 — an unprocessable remote
      //  reply (decode/shape failure) fails the awaiting operation with a
      //  Framework ProtocolError instead of leaking the codec's plain Error.
      if (receiver === undefined) pending.replyFailure(translateWireReplyDecodeError(error));
      else receiver.operationFailed(pending.id, translateWireReplyDecodeError(error), undefined);
    } finally {
      if (operationKind === 'actorJoin') {
        this.canonicalActorJoinHandoffs.delete(pending.id);
      }
    }
  }

  private resultFromReply(
    terminalResult: number,
    failureCode: number,
    payload: ServiceApplicationPayload | undefined,
    tail: ServiceStatefulReplyTail | undefined,
    targetNodeRid: string,
    actor: ServiceActorRef | undefined,
    canonicalActorJoinHandoffId?: string
  ): ServiceStatefulResult {
    let kindData: ReceiveKindData | undefined;
    if (tail?.kind === 'actorJoin' && actor !== undefined) {
      const joinedActor = { ...actor, nodeRid: targetNodeRid };
      const spot = tail.spot;
      kindData = {
        kind: 'actorJoinCompletion',
        joinResult: tail.joinResult,
        actor: joinedActor,
        location: {
          actor: joinedActor,
          spotId: spot?.spotId ?? null,
          spotGeneration: spot?.generation ?? 0n,
          membershipEpoch: tail.membershipEpoch ?? 1n
        },
        ...(tail.receiveChunkLimitBytes === undefined
          ? {}
          : { receiveChunkLimitBytes: tail.receiveChunkLimitBytes }),
        ...(payload === undefined ? {} : { replyContentType: payload.contentType }),
        ...(canonicalActorJoinHandoffId === undefined
          ? {}
          : { canonicalHandoffId: canonicalActorJoinHandoffId })
      } satisfies ActorJoinCompletionPayload;
    }
    return {
      terminalResult,
      failureCode,
      ...(tail?.kind === 'streamBindRejected' ? { failureMessage: tail.rejectionMessage } : {}),
      ...(payload === undefined ? {} : { payload }),
      ...(tail?.kind === 'streamBind'
        ? {
            streamBinding: {
              bindingGeneration: tail.bindingGeneration,
              authorityOwnerGeneration: tail.authorityOwnerGeneration
            }
          }
        : {}),
      ...(kindData === undefined ? {} : { kindData })
    };
  }

  validateActorFence(fence: ServiceActorRouteFence): ServiceActorState {
    if (
      !routingIdsEqual(fence.actor.nodeRid, this.nodeRid) ||
      fence.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('actor', fence.actor.actorId);
    }
    const actor = this.registry.requireActor(fence.actor);
    if (actor.authorityOwnerGeneration !== fence.authorityOwnerGeneration) {
      throw new ServiceStaleGenerationError('actor', fence.actor.actorId);
    }
    return actor;
  }

  setActorMessageFollowResolver(resolver: (fence: ServiceActorRouteFence) => boolean): void {
    this.actorMessageFollowResolver = resolver;
  }

  setActorJoinIngressRouter(route: ZLinkActorJoinIngressRouter): void {
    this.actorJoinIngressRouter = route;
  }

  setRelocationRequestAdmission(resolve: ServiceRelocationRequestAdmissionResolver): void {
    this.relocationRequestAdmission = resolve;
  }

  /** Keeps the replaced owner of one object for its Message Follow duration. */
  rememberRelocatedOwner(owner: ServiceRelocatedOwner, durationMs: number): void {
    const now = performance.now();
    for (const [key, current] of this.relocatedOwners)
      if (current.expiresAtMs <= now) this.relocatedOwners.delete(key);
    if (durationMs <= 0) return;
    this.relocatedOwners.set(relocatedOwnerKey(owner.kind, owner.id), {
      owner,
      expiresAtMs: now + durationMs
    });
  }

  private activeRelocatedOwner(
    kind: ServiceRelocatedOwner['kind'],
    id: string,
    objectGeneration: bigint
  ): ServiceRelocatedOwner | undefined {
    const current = this.relocatedOwners.get(relocatedOwnerKey(kind, id));
    return current !== undefined &&
      current.owner.objectGeneration === objectGeneration &&
      current.expiresAtMs > performance.now()
      ? current.owner
      : undefined;
  }

  private relocatedOwner(
    kind: ServiceRelocatedOwner['kind'],
    id: string,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    sender: ServiceIngressSender
  ): ServiceRelocatedOwner | undefined {
    const owner = this.activeRelocatedOwner(kind, id, objectGeneration);
    return owner !== undefined &&
      namesRelocationSource(owner.source, authorityOwnerGeneration, sender)
      ? owner
      : undefined;
  }

  /** A Ready Instance send keeps its requester while its relocation source relays it. */
  private relayedByRelocationSource(
    ingress: RawServiceIngressRecord,
    record: ServiceReadyInstanceRecord
  ): boolean {
    if (this.relocatedOwners.size === 0 || record.operationKind !== 'send') return false;
    const { route } = record;
    const owner = this.activeRelocatedOwner('spot', route.targetSpotId, route.objectGeneration);
    return (
      owner !== undefined &&
      owner.authorityOwnerGeneration === route.authorityOwnerGeneration &&
      namesRelocationSource(owner.source, owner.source.authorityOwnerGeneration, ingress)
    );
  }

  /** Names the owner of this node in a record that its relocation source still sent to the last one. */
  private withRelocatedOwner(
    record: ServiceStatefulWireRecord,
    ingress: RawServiceIngressRecord
  ): ServiceStatefulWireRecord {
    if (this.relocatedOwners.size === 0) return record;
    switch (record.kind) {
      case 'actorSend':
      case 'actorRequest':
      case 'spotSend':
      case 'spotRequest': {
        const { target } = record;
        const [kind, id, generation] =
          'actor' in target
            ? (['actor', target.actor.actorId, target.actor.generation] as const)
            : (['spot', target.spot.spotId, target.spot.generation] as const);
        const owner = this.relocatedOwner(
          kind,
          id,
          generation,
          target.authorityOwnerGeneration,
          ingress
        );
        if (owner === undefined) return record;
        const { authorityOwnerGeneration, ownerLeaseGeneration } = owner;
        return {
          ...record,
          target: { ...target, authorityOwnerGeneration, ownerLeaseGeneration }
        } as ServiceStatefulWireRecord;
      }
      case 'instanceSpot': {
        if (record.activation !== 'ready' || record.operationKind !== 'send') return record;
        const { route } = record;
        const owner = this.relocatedOwner(
          'spot',
          route.targetSpotId,
          route.objectGeneration,
          route.authorityOwnerGeneration,
          ingress
        );
        if (owner === undefined) return record;
        return {
          ...record,
          route: {
            ...route,
            ownerId: owner.ownerId,
            authorityOwnerGeneration: owner.authorityOwnerGeneration,
            leaseGeneration: owner.ownerLeaseGeneration
          }
        };
      }
      default:
        return record;
    }
  }

  validateActorMessageFence(fence: ServiceActorRouteFence): Pick<ServiceActorState, 'ref'>;
  validateActorMessageFence(
    fence: ServiceActorRouteFence,
    ingress: RawServiceIngressRecord,
    record: ServiceActorMessage,
    payloadFrame: Buffer | undefined,
    localReply?: ServiceStatefulMailboxData['reply'],
    signal?: AbortSignal
  ): Pick<ServiceActorState, 'ref'> | undefined;
  validateActorMessageFence(
    fence: ServiceActorRouteFence,
    ingress?: RawServiceIngressRecord,
    record?: ServiceActorMessage,
    payloadFrame?: Buffer,
    localReply?: ServiceStatefulMailboxData['reply'],
    signal?: AbortSignal
  ): Pick<ServiceActorState, 'ref'> | undefined {
    if (
      !routingIdsEqual(fence.actor.nodeRid, this.nodeRid) ||
      fence.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('actor', fence.actor.actorId);
    }
    if (record !== undefined && ingress !== undefined) {
      const admission = this.relocationRequestAdmission?.({
        kind: 'actor',
        target: fence,
        sender: ingress
      });
      if (
        admission?.kind === 'actor' &&
        this.routeTemporaryActorMessage(
          admission.route,
          ingress,
          record,
          payloadFrame!,
          localReply,
          signal
        )
      )
        return undefined;
    }
    const actor = this.registry.actor(fence.actor.actorId);
    if (
      (actor === undefined || actor.ref.generation === fence.actor.generation) &&
      this.actorMessageFollowResolver?.(fence) === true
    )
      return { ref: fence.actor };
    if (actor === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
        `Actor '${fence.actor.actorId}' has no current Ready authority.`
      );
    }
    if (
      actor.ref.generation === fence.actor.generation &&
      actor.authorityOwnerGeneration !== fence.authorityOwnerGeneration
    ) {
      if (
        fence.authorityOwnerGeneration > actor.authorityOwnerGeneration &&
        ingress !== undefined &&
        record !== undefined
      ) {
        this.routeNewerActorMessage(
          ingress,
          record,
          payloadFrame!,
          actor.authorityOwnerGeneration,
          localReply
        );
        return undefined;
      }
      throw new ServiceStaleGenerationError('actor', fence.actor.actorId);
    }
    return actor;
  }

  private routeNewerActorMessage(
    ingress: RawServiceIngressRecord,
    record: ServiceActorMessage,
    payloadFrame: Buffer,
    localAuthorityOwnerGeneration: bigint,
    localReply: ServiceStatefulMailboxData['reply']
  ): void {
    if (
      this.actorJoinIngressRouter !== undefined &&
      this.routeTemporaryActorMessage(
        this.actorJoinIngressRouter,
        ingress,
        record,
        payloadFrame,
        localReply
      )
    ) {
      ingress.onAdmitted?.();
      return;
    }

    const fence = record.target;
    const request = record.kind === 'actorRequest';
    const error = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.InvalidOperation,
      `Actor '${fence.actor.actorId}' received authority generation ${fence.authorityOwnerGeneration} with local generation ${localAuthorityOwnerGeneration} and no target temporary queue.`
    );
    this.reportActorIngressRejection(ingress, record, payloadFrame, error);
    if (request) throw error;
  }

  private reportActorIngressRejection(
    ingress: RawServiceIngressRecord,
    record: ServiceActorMessage,
    payloadFrame: Buffer,
    error: unknown
  ): void {
    const request = record.kind === 'actorRequest';
    const reporter = this.dispatchErrors;
    if (reporter?.captureEnabled() === true) {
      const flowEnabled = reporter.flow.flowCreationEnabled();
      const headerBytes = decodeMultipartParts(payloadFrame, (part) => part).at(0);
      const header =
        headerBytes === undefined ? undefined : decodeStreamHeader(headerBytes, flowEnabled);
      const flow = createInboundFlow(header?.flowId, header?.flowOrigin, flowEnabled, undefined);
      reporter.report({
        surface: ZLinkDispatchErrorSurface.SpotActor,
        messageKind: request
          ? ZLinkDispatchMessageKind.ActorRequest
          : ZLinkDispatchMessageKind.ActorSend,
        reason: ZLinkDispatchErrorReason.StaleTarget,
        action: request ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
        meshName: this.dispatchErrorMeshName,
        sourceRid: ingress.sourceRoutingId,
        actorId: record.target.actor.actorId,
        packetName: header?.name,
        correlationId: header?.correlationId ?? record.correlation?.toString(),
        flowId: flow?.flowId,
        flowOrigin: flow?.flowOrigin,
        error
      });
    }
  }

  private routeTemporaryActorMessage(
    route: ServiceRelocationActorIngressRouter,
    ingress: RawServiceIngressRecord,
    record: ServiceActorMessage,
    payloadFrame: Buffer,
    localReply: ServiceStatefulMailboxData['reply'],
    localSignal?: AbortSignal
  ): boolean {
    const fence = record.target;
    const request = record.kind === 'actorRequest';
    const parts = decodeMultipartParts(payloadFrame, (part) => part);
    const retainedSource: RawServiceIngressRecord = {
      command: ingress.command,
      wire: ingress.wire,
      sourceRoutingId: ingress.sourceRoutingId,
      sourceNodeGeneration: ingress.sourceNodeGeneration,
      sourceRoute: ingress.sourceRoute,
      requestSequence: ingress.requestSequence,
      requestSource: ingress.requestSource,
      reply: ingress.reply,
      parts: []
    };
    const reply = request ? (localReply ?? this.actorReplyPort(retainedSource, record)) : undefined;
    const reject = (error: unknown): void => {
      if (reply === undefined) {
        this.reportActorIngressRejection(retainedSource, record, payloadFrame, error);
        return;
      }
      const terminal = failure(error);
      writeTerminalErrorReply(ingress.applicationJobOwner, () =>
        reply(terminal.terminalResult, terminal.failureCode)
      );
      if (
        route !== this.actorJoinIngressRouter &&
        error instanceof Error &&
        error.cause !== undefined
      ) {
        this.reportRelocationAdmissionError(ingress, error.cause, {
          id: fence.actor.actorId,
          header: parts[0]
        });
      }
    };
    return route(
      routingIdsEqual(ingress.sourceRoutingId, this.nodeRid) ? 'local' : 'remote',
      {
        get requestSource() {
          return retainedSource.requestSource;
        },
        ...this.boundRequestAcknowledgment(retainedSource, record),
        target: fence,
        sourceNodeRid: ingress.sourceRoutingId,
        originalOperation: record.operation,
        ...actorRequestBudget(record.deadlineUnixMs),
        hopCount: record.messageFollowHopCount,
        boundSession: record.boundSession,
        originalReplyRouteId: record.correlation ?? 0n
      },
      parts,
      reply === undefined
        ? undefined
        : (replyParts) => {
            reply(RequestResult.Ok, 0, {
              packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
              contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
              payload: encodeMultipartPayload(replyParts)
            });
          },
      reject,
      async (signal) => {
        if (
          !request ||
          record.boundSession !== undefined ||
          record.sourceActor !== undefined ||
          !isDisconnectNotification(
            statefulIngressBody(retainedSource)
              .payloadDescriptor as ServiceStatefulMailboxData['payloadDescriptor'],
            parts
          )
        )
          await this.acceptRequestSource(retainedSource, localSignal ?? signal);
      },
      ingress.onAdmitted,
      localSignal
    );
  }

  private enqueueDirectSpotMessage(
    ingress: RawServiceIngressRecord,
    wire: Extract<ServiceStatefulWireRecord, { readonly kind: 'spotSend' | 'spotRequest' }>,
    payloadFrame: Buffer,
    localReply?: ServiceStatefulMailboxData['reply'],
    signal?: AbortSignal
  ): RawServicePumpResult {
    const request = wire.kind === 'spotRequest';
    const reply = localReply ?? (request ? this.replyPort(ingress, wire.correlation) : undefined);
    const admission = this.relocationRequestAdmission?.({
      kind: 'spot',
      target: wire.target,
      sender: ingress
    });
    if (
      admission === undefined &&
      wire.messageFollowHopCount === 0 &&
      this.objectIngressOpen?.() === false
    )
      return this.rejectObjectIngress(ingress, reply);
    let resolveConfirmation!: (accepted: boolean) => void;
    const confirmation =
      admission?.kind === 'spot'
        ? new Promise<boolean>((resolve) => {
            resolveConfirmation = resolve;
          })
        : undefined;
    let target = wire.target;
    if (confirmation === undefined) {
      if (localReply !== undefined) {
        const current = this.acceptLocalSpotAuthority(target);
        if (current === undefined) {
          const result = internalFrameworkWireReply(
            ZLinkFrameworkInternalErrorKind.ActorLocationStale
          );
          writeTerminalErrorReply(ingress.applicationJobOwner, () =>
            localReply(result.terminalResult, result.failureCode)
          );
          return 'infrastructure';
        }
        target = current;
      }
      this.validateDirectSpotFence(target);
    }
    let applicationJob: ApplicationJobRecordLease | undefined;
    const queued = this.enqueueFrame(
      'application',
      ingress,
      `spot:${target.spot.spotId}`,
      payloadFrame,
      {
        receiveKind: request ? ReceiveKind.SpotRequest : ReceiveKind.SpotSend,
        operationKind: request ? OperationKind.SpotRequest : 0,
        ...(wire.correlation === undefined ? {} : { correlation: wire.correlation }),
        sourceSpotId: wire.sourceSpotId,
        targetSpot: target.spot,
        reply,
        ...(admission?.kind === 'spot' && confirmation !== undefined
          ? {
              spotTargetAdmission: {
                activation: admission.activation,
                confirmed: confirmation
              }
            }
          : {})
      },
      (acceptedApplicationJob) => {
        applicationJob = acceptedApplicationJob;
      }
    );
    if (admission?.kind === 'spot' && confirmation !== undefined && queued === 'application') {
      const reject = (error?: unknown): false => {
        const terminal =
          localReply === undefined
            ? internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.SpotGenerationStale)
            : internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.RequestTargetNotFound);
        writeTerminalErrorReply(applicationJob, () =>
          reply?.(terminal.terminalResult, terminal.failureCode)
        );
        if (error !== undefined || !request)
          this.reportRelocationAdmissionError(ingress, error, undefined, request);
        return false;
      };
      void Promise.resolve()
        .then(async () => {
          const confirmed = await admission.confirm(signal);
          if (confirmed === 'sourceKeeps') return false;
          if (confirmed === 'stale') return reject();
          await this.acceptRequestSource(ingress, signal);
          signal?.throwIfAborted();
          ingress.onAdmitted?.();
          return true;
        })
        .catch(reject)
        .then(resolveConfirmation);
    }
    return queued;
  }

  private reportRelocationAdmissionError(
    ingress: RawServiceIngressRecord,
    error: unknown,
    actor?: { readonly id: string; readonly header?: Buffer },
    request = true
  ): void {
    const reporter = this.dispatchErrors;
    if (reporter?.captureEnabled() !== true) return;
    const flowEnabled = reporter.flow.flowCreationEnabled();
    const header =
      actor?.header === undefined ? undefined : decodeStreamHeader(actor.header, flowEnabled);
    const flow = createInboundFlow(header?.flowId, header?.flowOrigin, flowEnabled, undefined);
    reporter.report({
      surface:
        actor === undefined
          ? ZLinkDispatchErrorSurface.SpotRoute
          : ZLinkDispatchErrorSurface.SpotActor,
      messageKind: !request
        ? ZLinkDispatchMessageKind.Send
        : actor === undefined
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.ActorRequest,
      reason: ZLinkDispatchErrorReason.StaleTarget,
      action: request ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
      sourceRid: ingress.sourceRoutingId,
      meshName: this.dispatchErrorMeshName,
      actorId: actor?.id,
      packetName: header?.name,
      correlationId: header?.correlationId,
      flowId: flow?.flowId,
      flowOrigin: flow?.flowOrigin,
      error
    });
  }

  private validateSpotFence(fence: ServiceSpotRouteFence): ServiceSpotState {
    if (
      !routingIdsEqual(fence.targetNodeRid, this.nodeRid) ||
      fence.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', fence.spot.spotId);
    }
    const spot = this.registry.requireSpot(fence.spot);
    if (spot.authorityOwnerGeneration !== fence.authorityOwnerGeneration) {
      throw new ServiceStaleGenerationError('spot', fence.spot.spotId);
    }
    return spot;
  }

  validateDirectSpotFence(fence: ServiceSpotRouteFence): ServiceSpotState {
    if (
      !routingIdsEqual(fence.targetNodeRid, this.nodeRid) ||
      fence.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Spot '${fence.spot.spotId}' targets an unavailable owner route.`
      );
    }
    const spot = this.registry.spot(fence.spot.spotId);
    if (spot === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
        `Spot '${fence.spot.spotId}' has no current Ready authority.`
      );
    }
    if (spot.state !== 'ready') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Spot '${fence.spot.spotId}' is not Ready.`
      );
    }
    if (spot.kind === 'entry') {
      if (!isEntrySpotFence(fence)) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          `Entry Spot '${fence.spot.spotId}' has an invalid owner fence.`
        );
      }
      return spot;
    }
    const current = this.directSpotRoutes.get(directSpotKey(spot.ref.spotId));
    if (current === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Spot '${fence.spot.spotId}' has no current owner route.`
      );
    }
    if (
      !routingIdsEqual(current.targetNodeRid, this.nodeRid) ||
      current.targetNodeGeneration !== this.nodeGeneration ||
      current.ownerLeaseGeneration !== fence.ownerLeaseGeneration ||
      (current.spot.generation === fence.spot.generation &&
        current.authorityOwnerGeneration !== fence.authorityOwnerGeneration)
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `Spot '${fence.spot.spotId}' has a stale owner fence.`
      );
    }
    return spot;
  }

  private findSpotMessageFollow(
    source: ServiceSpotRouteFence,
    objectKind?: ServiceSpotMessageFollowState['objectKind']
  ): ServiceSpotMessageFollowState | null | undefined {
    const state = this.spotMessageFollow.get(spotKey(source.spot));
    if (
      state === undefined ||
      (objectKind !== undefined && state.objectKind !== objectKind) ||
      !sameDirectSpotRouteIdentity(state.source, source)
    ) {
      return undefined;
    }
    if (state.expiresAtMs !== undefined && state.expiresAtMs <= performance.now()) {
      this.failExpiredSpotMessageFollow(
        state,
        new ServiceStaleGenerationError('spot', state.source.spot.spotId)
      );
      return null;
    }
    return state;
  }

  /** A mailbox turn may outlive the source while it awaits sender authority. */
  followSelectedSpot(record: ServiceMailboxRecord): boolean {
    if (this.spotMessageFollow.size === 0) return false;
    const ingress = record.ingress;
    const message = record.stateful as ServiceStatefulMailboxData;
    if (
      ingress === undefined ||
      message.targetSpot === undefined ||
      !this.spotMessageFollow.has(spotKey(message.targetSpot))
    )
      return false;
    const wire = decodeStatefulHeader(ingress.wire);
    if (wire.kind !== 'spotSend' && wire.kind !== 'spotRequest') return false;
    // The mailbox already took the original permit. Follow owns the stable buffers
    // until relay or restoration and must not take that permit a second time.
    const applicationJobOwner = this.raw.takeResidentIngress(partsByteLength(ingress.parts));
    try {
      return (
        this.holdOrRelaySpotMessage({ ...ingress, applicationJobOwner }, wire, message.reply) !==
        undefined
      );
    } finally {
      applicationJobOwner.close();
    }
  }

  private holdOrRelaySpotMessage(
    ingress: RawServiceIngressRecord,
    wire: Exclude<ServiceSpotMessageFollowWire, ServiceSpotPublishWire>,
    localReply?: ServiceSpotMessageFollowRecord['localReply']
  ): RawServicePumpResult | undefined {
    const instance = wire.kind === 'instanceSpot';
    const state = this.findSpotMessageFollow(
      instance ? instanceRouteAsDirectRoute(wire.route) : wire.target,
      instance ? 'instanceSpot' : undefined
    );
    if (state == null) return undefined;
    if (instance) this.validateInstanceIngress(ingress, wire);
    const bytes = ingress.parts.reduce((sum, part) => sum + part.byteLength, 0);
    const retained = shareIngressOwnership(ingress);
    holdSpotMessage(state, {
      ingress: instance ? { ...retained, onAdmitted: undefined } : retained,
      wire,
      localReply,
      bytes
    });
    if (instance) ingress.onAdmitted?.();
    if (state.target !== undefined) void this.drainSpotMessageFollow(state);
    return 'application';
  }

  private restoreSpotMessageFollowRecord(
    state: ServiceSpotMessageFollowState,
    retained: ServiceSpotMessageFollowRecord
  ): RawServicePumpResult {
    const { ingress, wire } = retained;
    if (wire.kind === 'logicalMulticast') {
      const spot = this.registry.requireSpot(state.source.spot);
      const owner = this.raw.takeResidentIngress(retained.bytes);
      try {
        const applicationJob = owner.acquire('application');
        return this.enqueueSpotPublish(spot, ingress, wire, applicationJob)
          ? 'application'
          : 'protocolError';
      } finally {
        owner.close();
      }
    }
    if (wire.kind === 'instanceSpot') {
      return this.enqueueInstanceSpot(
        ingress,
        wire,
        ingress.parts[1]!,
        statefulIngressMetadata(ingress),
        retained.localReply
      );
    }
    this.validateDirectSpotFence(wire.target);
    // Restoring a retained record transfers its existing admission.
    return this.enqueueFrame(
      'application',
      ingress,
      `spot:${wire.target.spot.spotId}`,
      ingress.parts[1]!,
      {
        receiveKind: wire.kind === 'spotSend' ? ReceiveKind.SpotSend : ReceiveKind.SpotRequest,
        operationKind: wire.kind === 'spotRequest' ? OperationKind.SpotRequest : 0,
        ...(wire.correlation === undefined ? {} : { correlation: wire.correlation }),
        sourceSpotId: wire.sourceSpotId,
        targetSpot: wire.target.spot,
        ...(wire.kind === 'spotRequest' ? { reply: this.replyPort(ingress, wire.correlation) } : {})
      }
    );
  }

  private async drainSpotMessageFollow(state: ServiceSpotMessageFollowState): Promise<void> {
    if (state.forwarding !== undefined || state.target === undefined) return;
    try {
      while (state.queuedCount > 0 && this.findSpotMessageFollow(state.source) === state) {
        const current = this.peekSpotMessageFollow(state)!;
        state.forwarding = current;
        try {
          const { wire } = current;
          // The relocation carried every publish; one never follows the Spot by its address.
          if (wire.kind === 'logicalMulticast') continue;
          const correlation = statefulCorrelation(wire);
          const metadataFrame = statefulIngressMetadata(current.ingress);
          const payloadFrame = current.ingress.parts[1]!;
          const payload = serviceApplicationPayload(
            statefulIngressBody(current.ingress),
            payloadFrame
          );
          if (wire.kind === 'instanceSpot' && wire.operationKind === 'send') {
            await this.relayInstanceSpotOneWay(wire, state.target, 0, payload, metadataFrame);
            continue;
          }
          const hop = nextSpotMessageFollowHop(
            wire.kind === 'instanceSpot' ? 0 : wire.messageFollowHopCount
          );
          if (hop === undefined) {
            this.replyFailure(
              current.ingress,
              correlation,
              new ServiceStaleGenerationError('spot', state.source.spot.spotId),
              current.localReply
            );
            continue;
          }
          const header =
            wire.kind === 'instanceSpot'
              ? encodeInstanceSpotHeader(
                  {
                    targetNodeRid: state.target.targetNodeRid,
                    targetNodeGeneration: state.target.targetNodeGeneration,
                    targetSpotId: state.target.spot.spotId,
                    objectGeneration: state.target.spot.generation,
                    ownerId: state.target.ownerId!,
                    authorityOwnerGeneration: state.target.authorityOwnerGeneration,
                    leaseGeneration: state.target.ownerLeaseGeneration,
                    storeVersion: state.target.storeVersion
                  },
                  this.nodeGeneration,
                  this.nodeRid,
                  wire.sourceSpotId,
                  wire.operationKind,
                  wire.operation,
                  wire.replyRouteId,
                  metadataFrame,
                  wire.instanceIntent,
                  payload
                )
              : encodeSpotHeader(
                  wire.kind,
                  wire.sourceSpotId,
                  state.target,
                  correlation,
                  wire.operation,
                  hop,
                  payload
                );
          const parts = [header, payloadFrame];
          if (correlation === undefined) {
            if (!(await this.raw.sendService(state.target.targetNodeRid, parts))) continue;
          } else {
            try {
              const remainingMs = Math.max(
                1,
                Math.min(30_000, Math.ceil(state.expiresAtMs! - performance.now()))
              );
              const pending = this.raw.beginInfrastructureRequest(remainingMs);
              const reply = await requestDurableService(
                this.raw,
                state.target.targetNodeRid,
                parts,
                pending,
                'spot message follow'
              );
              pending.complete(reply);
              if (current.localReply === undefined) {
                this.raw.replyService(current.ingress, reply);
              } else {
                const terminal = decodeStatefulReply(
                  reply,
                  correlation,
                  wire.kind === 'instanceSpot' ? 'instanceSpotRequest' : 'spotRequest'
                );
                current.localReply(terminal.terminalResult, terminal.failureCode, terminal.payload);
              }
            } catch (error) {
              this.replyFailure(current.ingress, correlation, error, current.localReply);
            }
          }
          await this.notifySpotMessageFollowSource(state, current);
        } finally {
          this.takeSpotMessageFollow(state);
        }
      }
    } finally {
      state.forwarding = undefined;
    }
  }

  private async notifySpotMessageFollowSource(
    state: ServiceSpotMessageFollowState,
    current: ServiceSpotMessageFollowRecord
  ): Promise<void> {
    const target = state.target;
    const suppressionFence = state.suppressionFence;
    if (target === undefined || suppressionFence === undefined) return;
    const claim = this.spotMessageFollowSuppression.begin(suppressionFence);
    if (claim === undefined) return;
    const operationLow =
      current.ingress.requestSequence !== undefined && current.ingress.requestSequence !== 0n
        ? current.ingress.requestSequence
        : this.nextMessageFollowOperation++;
    const accepted = await this.raw.sendService(current.ingress.sourceRoutingId, [
      encodeMessageFollowHeader({
        source: messageFollowSpotRoute(state.source),
        target: messageFollowSpotRoute(target),
        hopCount: 1,
        queuedMessages: Math.min(state.queuedCount, 0xffff_ffff),
        queuedBytes: Math.min(state.queuedBytes, 0xffff_ffff),
        originalOperation: {
          high: this.nodeGeneration,
          low: operationLow
        },
        originalReplyRouteId: current.ingress.requestSequence ?? 0n
      })
    ]);
    if (accepted) {
      this.spotMessageFollowSuppression.markSent(claim);
    } else {
      this.spotMessageFollowSuppression.abort(claim);
    }
  }

  private failExpiredSpotMessageFollow(state: ServiceSpotMessageFollowState, error: Error): void {
    this.removeSpotMessageFollow(state);
    this.endWaitingSpotMessages(state, (current) => {
      const correlation = statefulCorrelation(current.wire);
      if (current.wire.kind === 'instanceSpot' && current.wire.operationKind === 'send') {
        const spotId = state.source.spot.spotId;
        this.reportInstanceSpotDrop(current.wire, spotId, instanceSpotFollowUnavailable(spotId));
      } else {
        this.replyFailure(current.ingress, correlation, error, current.localReply);
      }
    });
  }

  /** Ends and takes out every record that is not being forwarded. */
  private endWaitingSpotMessages(
    state: ServiceSpotMessageFollowState,
    end?: (record: ServiceSpotMessageFollowRecord) => void
  ): void {
    for (let index = state.queuedHead; index < state.queued.length; index++) {
      const record = state.queued[index];
      if (record === undefined || record === state.forwarding) continue;
      end?.(record);
      this.releaseSpotMessageFollowRecord(state, index);
    }
  }

  private exactSpotMessageFollow(
    seal: ServiceSpotMessageFollowSeal
  ): ServiceSpotMessageFollowState | undefined {
    const state = this.spotMessageFollow.get(seal.key);
    return state?.seal.serial === seal.serial ? state : undefined;
  }

  private removeSpotMessageFollow(state: ServiceSpotMessageFollowState): void {
    if (this.spotMessageFollow.get(state.seal.key) === state) {
      this.spotMessageFollow.delete(state.seal.key);
    }
    if (state.suppressionFence !== undefined) {
      this.spotMessageFollowSuppression.expireRoute(state.suppressionFence);
    }
  }

  private peekSpotMessageFollow(
    state: ServiceSpotMessageFollowState
  ): ServiceSpotMessageFollowRecord | undefined {
    while (state.queuedHead < state.queued.length && state.queued[state.queuedHead] === undefined) {
      state.queuedHead += 1;
    }
    return state.queued[state.queuedHead];
  }

  private takeSpotMessageFollow(state: ServiceSpotMessageFollowState): void {
    const current = this.peekSpotMessageFollow(state);
    if (current === undefined) return;
    this.releaseSpotMessageFollowRecord(state, state.queuedHead++);
    if (state.queuedCount === 0) {
      state.queued.length = 0;
      state.queuedHead = 0;
    } else if (shouldCompactBackingArray(state.queuedHead, state.queued.length)) {
      state.queued.splice(0, state.queuedHead);
      state.queuedHead = 0;
    }
  }

  private releaseSpotMessageFollowRecord(
    state: ServiceSpotMessageFollowState,
    index: number
  ): void {
    const record = state.queued[index]!;
    record.ingress.applicationJobOwner?.close();
    state.queued[index] = undefined;
    state.queuedCount -= 1;
    state.queuedBytes -= record.bytes;
  }

  private actorFence(actor: ServiceActorRef): ServiceActorRouteFence {
    const route = this.tryActorFence(actor);
    if (route === undefined) throw new ServiceStaleGenerationError('actor', actor.actorId);
    return route;
  }

  private tryActorFence(actor: ServiceActorRef): ServiceActorRouteFence | undefined {
    const local = routingIdsEqual(actor.nodeRid, this.nodeRid)
      ? this.registry.actor(actor.actorId)
      : undefined;
    if (local !== undefined && sameActorRef(local.ref, actor)) {
      return {
        actor,
        targetNodeGeneration: this.nodeGeneration,
        authorityOwnerGeneration: local.authorityOwnerGeneration,
        ownerLeaseGeneration: this.nodeGeneration
      };
    }
    const route = this.actorRoutes.get(actorKey(actor));
    return route !== undefined && sameActorRef(route.actor, actor) ? route : undefined;
  }

  private acceptCanonicalActorFence(
    actor: ServiceActorRef,
    fence: ServiceCanonicalActorJoinCandidate['actorFence']
  ): ServiceActorRouteFence | undefined {
    // Canonical command 28 carries the current Location Store authority
    // snapshot selected for this attempt. A private Core route may describe a
    // previous visit to the same owner, so it cannot veto that snapshot; the
    // receiving runtime validates every field against the Store before
    // application admission (spec 15 section 4.2 / spec 51 section 9).
    // Object/authority/lease are bounded counters.  Node lifecycle is a
    // full-range opaque token, where only zero represents absence.
    if (
      actor.generation <= 0n ||
      fence.targetNodeGeneration === 0n ||
      fence.authorityOwnerGeneration <= 0n ||
      fence.ownerLeaseGeneration <= 0n
    ) {
      return undefined;
    }
    return {
      actor,
      targetNodeGeneration: fence.targetNodeGeneration,
      authorityOwnerGeneration: fence.authorityOwnerGeneration,
      ownerLeaseGeneration: fence.ownerLeaseGeneration
    };
  }

  private trySpotFence(
    targetNodeRid: string,
    spot: ServiceSpotRef
  ): ServiceSpotRouteFence | undefined {
    const local = routingIdsEqual(targetNodeRid, this.nodeRid)
      ? this.registry.spot(spot.spotId)
      : undefined;
    if (local !== undefined && sameSpotRef(local.ref, spot)) {
      return {
        spot,
        targetNodeRid,
        targetNodeGeneration: this.nodeGeneration,
        authorityOwnerGeneration: local.authorityOwnerGeneration,
        ownerLeaseGeneration: this.nodeGeneration
      };
    }
    const route = this.spotRoutes.get(spotKey(spot));
    return route !== undefined &&
      routingIdsEqual(route.targetNodeRid, targetNodeRid) &&
      sameSpotRef(route.spot, spot)
      ? route
      : undefined;
  }

  /**
   * Entry Spot owner fence: G is the target descriptor's lifecycle generation
   * (spec 05-location-relocation/01-location-runtime). No descriptor, no fence.
   */
  tryEntrySpotFence(
    targetNodeRid: string,
    targetSpotId?: string
  ): ServiceDirectSpotRouteFence | undefined {
    const local = routingIdsEqual(targetNodeRid, this.nodeRid);
    const targetNodeGeneration = local
      ? this.nodeGeneration
      : this.raw.peerLifecycleGeneration(targetNodeRid);
    if (targetNodeGeneration === undefined) return undefined;
    return {
      spot: {
        spotId: targetSpotId ?? (local ? this.entrySpot().ref.spotId : targetNodeRid),
        generation: targetNodeGeneration
      },
      targetNodeRid,
      targetNodeGeneration,
      authorityOwnerGeneration: targetNodeGeneration,
      ownerLeaseGeneration: targetNodeGeneration,
      storeVersion: `entry:${targetNodeGeneration}`
    };
  }

  private acceptSpotAuthority(
    requested: ServiceDirectSpotRouteFence
  ): ServiceDirectSpotRouteFence | undefined {
    if (routingIdsEqual(requested.targetNodeRid, this.nodeRid))
      return this.acceptLocalSpotAuthority(requested);
    this.rememberSpotRoute(requested);
    return this.directSpotRoutes.get(directSpotKey(requested.spot.spotId));
  }

  private acceptLocalSpotAuthority<T extends ServiceSpotRouteFence>(
    requested: T
  ): T | ServiceDirectSpotRouteFence | undefined {
    const { spot, targetNodeGeneration } = requested;
    const local = this.registry.spot(spot.spotId);
    if (
      local?.kind === 'entry' &&
      sameSpotRef(local.ref, spot) &&
      targetNodeGeneration === this.nodeGeneration &&
      requested.authorityOwnerGeneration === local.authorityOwnerGeneration &&
      isEntrySpotFence(requested)
    ) {
      return requested;
    }
    const current = this.directSpotRoutes.get(directSpotKey(spot.spotId));
    return local !== undefined &&
      local.state === 'ready' &&
      targetNodeGeneration === this.nodeGeneration &&
      current !== undefined &&
      routingIdsEqual(current.targetNodeRid, this.nodeRid) &&
      current.targetNodeGeneration === this.nodeGeneration &&
      current.ownerLeaseGeneration === requested.ownerLeaseGeneration &&
      (current.spot.generation !== requested.spot.generation ||
        current.authorityOwnerGeneration === requested.authorityOwnerGeneration)
      ? current
      : undefined;
  }

  private ingressSourceGeneration(ingress: RawServiceIngressRecord): bigint {
    if (ingress.sourceNodeGeneration !== undefined) return ingress.sourceNodeGeneration;
    if (routingIdsEqual(ingress.sourceRoutingId, this.nodeRid)) return this.nodeGeneration;
    throw requestSourceUnavailable(ingress.sourceRoutingId);
  }

  private commitJoinedActor(
    actor: ServiceActorRef,
    spot: ServiceSpotRef,
    membershipEpoch: bigint,
    onTargetLifecycleCompleted?: () => void | Promise<void>
  ): void {
    const current = this.registry.actor(actor.actorId);
    const previousActor = current?.ref ?? actor;
    const previousSpot = current?.spot;
    const previousSpotState =
      previousSpot === undefined ? undefined : this.registry.spot(previousSpot.spotId);
    const previousMembershipEpoch = current?.membershipEpoch ?? membershipEpoch - 1n;
    if (current === undefined) {
      this.registry.restoreActor(
        { ...actor, nodeRid: this.nodeRid },
        'actor',
        spot,
        membershipEpoch
      );
    } else {
      this.registry.joinActor(current.ref, spot);
    }
    const committed = this.registry.requireActor({
      ...actor,
      nodeRid: this.nodeRid
    });
    const targetSpot = this.registry.spot(spot.spotId);
    if (targetSpot?.kind !== 'entry') {
      this.enqueueActorControl(
        spot.spotId,
        {
          kind: 'actorControl',
          lifecycleKind: ActorLifecycleKind.Joined,
          previousActor,
          currentActor: committed.ref,
          previousSpotId: previousSpot?.spotId ?? null,
          currentSpotId: spot.spotId,
          previousSpotGeneration: previousSpot?.generation ?? 0n,
          currentSpotGeneration: spot.generation,
          previousMembershipEpoch,
          currentMembershipEpoch: committed.membershipEpoch,
          resultCode: 0
        },
        onTargetLifecycleCompleted
      );
    }
    if (
      routingIdsEqual(actor.nodeRid, this.nodeRid) &&
      previousSpot !== undefined &&
      previousSpot.spotId !== spot.spotId &&
      previousSpotState?.ref.generation === previousSpot.generation &&
      (previousSpotState.kind === 'entry' || previousSpotState.kind === 'user')
    ) {
      // A same-node Core join commits the target membership and publishes
      // the source LEFT control separately. Remote joins use the formal
      // transfer source terminal instead; the wire ActorRef still identifies
      // the source owner, so a remote target must not publish a second LEFT.
      this.enqueueActorControl(previousSpot.spotId, {
        kind: 'actorControl',
        lifecycleKind: ActorLifecycleKind.Left,
        previousActor,
        currentActor: previousActor,
        previousSpotId: previousSpot.spotId,
        currentSpotId: spot.spotId,
        previousSpotGeneration: previousSpot.generation,
        currentSpotGeneration: spot.generation,
        previousMembershipEpoch,
        currentMembershipEpoch: committed.membershipEpoch,
        resultCode: 0
      });
    }
  }

  private requireOpen(): void {
    if (this.closed) throw new Error('Stateful runtime is closed.');
  }
}

function isEntrySpotFence(fence: ServiceSpotRouteFence): boolean {
  return (
    fence.spot.generation === fence.targetNodeGeneration &&
    fence.authorityOwnerGeneration === fence.targetNodeGeneration &&
    fence.ownerLeaseGeneration === fence.targetNodeGeneration
  );
}

function instanceActivationOutcome(error: unknown): string {
  if (isAbortError(error)) return 'shutdown';
  if (error instanceof ZLinkFrameworkException) {
    switch (error.kind) {
      case ZLinkFrameworkErrorKind.DeadlineExceeded:
        return 'timed_out';
      case ZLinkFrameworkErrorKind.ShuttingDown:
        return 'shutdown';
      case ZLinkFrameworkErrorKind.AlreadyExists:
        return 'conflict';
      case ZLinkFrameworkErrorKind.InvalidOperation:
        return 'fenced';
      case ZLinkFrameworkErrorKind.Unavailable:
        return 'store_failure';
    }
  }
  return 'rejected';
}

// Session binding §7 authenticates the body against the binding in the Actor turn.
// A forwarding node may deliver this after the Session owner has already exited.
function isDisconnectNotification(
  descriptor: ServiceStatefulMailboxData['payloadDescriptor'],
  payload: Buffer | readonly Buffer[]
): boolean {
  if (
    descriptor?.packetName !== SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME ||
    descriptor.contentType !== SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
  )
    return false;
  try {
    const parts = Buffer.isBuffer(payload)
      ? decodeMultipartParts(payload, (part) => part)
      : payload;
    if (parts.length !== 2) return false;
    const header = decodeStreamHeader(parts[0]!, false);
    return (
      header.kind === ZLinkStreamMessageKind.Request &&
      header.name === ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET
    );
  } catch {
    return false;
  }
}

function readSpotRequestDeadlineMonotonicMs(
  payloadDescriptor: ServiceStatefulMailboxData['payloadDescriptor'],
  payloadFrame: Buffer
): number | undefined {
  if (payloadDescriptor?.contentType !== SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE) return undefined;
  try {
    const headerBytes = decodeMultipartParts(payloadFrame, (part) => part).at(0);
    if (headerBytes === undefined) return undefined;
    const deadline = decodeChannelHeaderRecord(headerBytes).deadline;
    if (typeof deadline !== 'string') return undefined;
    const parsed = parseStrictRfc3339Ms(deadline);
    if (parsed === undefined) return undefined;
    const remainingMs = parsed - Date.now();
    if (remainingMs <= 0) return undefined;
    return performance.now() + remainingMs;
  } catch {
    return undefined;
  }
}

function relativeOperationDeadline(delayMs: number): {
  readonly signal: AbortSignal;
  close(): void;
} {
  const controller = new AbortController();
  const expire = () =>
    controller.abort(
      createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        'Operation deadline exceeded.'
      )
    );
  const timeout = delayMs <= 0 ? (expire(), undefined) : scheduleDeadline(expire, delayMs);
  return {
    signal: controller.signal,
    close: () => timeout?.cancel()
  };
}

function operationDeadline(deadlineUnixMs: bigint): InstanceActivationDeadline & { close(): void } {
  const controller = new AbortController();
  const delay = Number(deadlineUnixMs - BigInt(Date.now()));
  const expire = () =>
    controller.abort(
      createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        'Operation deadline exceeded.'
      )
    );
  const timeout = delay <= 0 ? (expire(), undefined) : scheduleDeadline(expire, delay);
  const close = () => timeout?.cancel();
  return {
    signal: controller.signal,
    claimReady() {
      if (deadlineUnixMs <= BigInt(Date.now())) expire();
      controller.signal.throwIfAborted();
      close();
    },
    close
  };
}

function operationReplayExpired(replayExpiresAtMs: number): boolean {
  return performance.now() > replayExpiresAtMs;
}

function remainingDeadlineMs(deadlineUnixMs: bigint): number {
  const remainingMs = deadlineUnixMs - BigInt(Date.now());
  if (remainingMs <= 0n) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
      'Stateful request exceeded its end-to-end deadline.',
      true
    );
  }
  return Number(remainingMs);
}

function userSpotOperationFingerprint(
  record: ServiceUserSpotCreateRecord | ServiceUserSpotCloseRecord | ServiceActorCreateRecord
): string {
  const { correlation: _correlation, ...semantic } = record;
  return JSON.stringify(semantic, (_key, value: unknown) =>
    typeof value === 'bigint' ? `${value}n` : value
  );
}

function requestSourceUnavailable(nodeRid: string): ZLinkFrameworkException {
  return new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    `Request source '${nodeRid}' has no live MeshNode descriptor.`
  );
}

function activationRefused(): ZLinkFrameworkException {
  return new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    'Instance cold activation authority was refused.'
  );
}

function localSubmitFailure(error: unknown): number {
  if (isZLinkBackendResultError(error) && error.operation === 'submit') {
    return error.result;
  }
  throw error;
}

function failure(error: unknown): ServiceStatefulResult {
  if (error instanceof ServiceStaleGenerationError) {
    return internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale);
  }
  if (error instanceof ZLinkFrameworkException) {
    return internalFrameworkWireReply(error);
  }
  return {
    ...internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.RequestFailed),
    cause: error
  };
}

function actorKey(actor: Pick<ServiceActorRef, 'actorId' | 'generation'>): string {
  return `${actor.actorId}\0${actor.generation}`;
}

function sameSessionBinding(left: ServiceSessionBinding, right: ServiceSessionBinding): boolean {
  return (
    sameActorRef(left.actor, right.actor) &&
    routingIdsEqual(left.sessionRid, right.sessionRid) &&
    sameSessionOwnerIdentity(left, right) &&
    left.bindingGeneration === right.bindingGeneration
  );
}

function sameSessionOwnerIdentity(
  left: Pick<
    ServiceSessionBinding,
    | 'sessionOwnerNodeRid'
    | 'sessionOwnerNodeGeneration'
    | 'sessionOwnerId'
    | 'sessionOwnerLeaseGeneration'
  >,
  right: Pick<
    ServiceSessionBinding,
    | 'sessionOwnerNodeRid'
    | 'sessionOwnerNodeGeneration'
    | 'sessionOwnerId'
    | 'sessionOwnerLeaseGeneration'
  >
): boolean {
  return (
    routingIdsEqual(left.sessionOwnerNodeRid, right.sessionOwnerNodeRid) &&
    left.sessionOwnerNodeGeneration === right.sessionOwnerNodeGeneration
  );
}

function requireSessionOwnerIdentity(binding: ServiceSessionBinding): {
  readonly nodeGeneration: bigint;
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
} {
  if (
    binding.sessionOwnerNodeGeneration === undefined ||
    binding.sessionOwnerId === undefined ||
    binding.sessionOwnerLeaseGeneration === undefined
  ) {
    throw new ServiceWireProtocolError(
      `Session binding '${binding.sessionRid}' omits its owner lifecycle identity.`
    );
  }
  return {
    nodeGeneration: binding.sessionOwnerNodeGeneration,
    ownerId: binding.sessionOwnerId,
    leaseGeneration: binding.sessionOwnerLeaseGeneration
  };
}

function sessionDeliveryKey(
  binding: Pick<
    ServiceSessionBinding,
    | 'actor'
    | 'sessionRid'
    | 'sessionOwnerNodeRid'
    | 'sessionOwnerNodeGeneration'
    | 'sessionOwnerId'
    | 'bindingGeneration'
  >
): string {
  return (
    `${actorKey(binding.actor)}\0${encodeRoutingIdStorageHex(binding.sessionOwnerNodeRid)}\0${encodeRoutingIdStorageHex(binding.sessionRid)}` +
    `\0${binding.sessionOwnerNodeGeneration ?? ''}` +
    `\0${binding.sessionOwnerId ?? ''}` +
    `\0${binding.bindingGeneration}`
  );
}

/** Matches the binding only. sessionOwnerFenceMatches fences the lease. */
function exactRetiredDelivery(
  binding: ServiceSessionBinding,
  retired: ServiceRetiredBoundSessionRouteFence
): boolean {
  return (
    routingIdsEqual(binding.sessionRid, retired.sessionRid) &&
    routingIdsEqual(binding.sessionOwnerNodeRid, retired.sessionOwnerNodeRid) &&
    binding.sessionOwnerNodeGeneration === retired.sessionOwnerNodeGeneration &&
    binding.sessionOwnerId === retired.sessionOwnerId &&
    binding.bindingGeneration === retired.retiredBindingGeneration
  );
}

function replacementNoticeKey(
  record: Extract<ServiceStatefulWireRecord, { readonly kind: ExactRetiredBindingCommand }>
): string {
  return (
    `${actorKey(record.actorAuthority.actor)}\0${encodeRoutingIdStorageHex(record.retiredSession.sessionOwnerNodeRid)}` +
    `\0${record.actorAuthority.targetNodeGeneration}` +
    `\0${record.actorAuthority.authorityOwnerGeneration}` +
    `\0${record.actorAuthority.ownerLeaseGeneration}` +
    `\0${record.retiredSession.sessionOwnerNodeGeneration}` +
    `\0${record.retiredSession.sessionOwnerId}` +
    `\0${record.retiredSession.sessionOwnerLeaseGeneration}` +
    `\0${encodeRoutingIdStorageHex(record.retiredSession.sessionRid)}` +
    `\0${record.retiredSession.retiredBindingGeneration}`
  );
}

function actorAuthorityFromRoute(route: ServiceActorRouteFence): ServiceBoundSessionActorAuthority {
  return {
    actor: route.actor,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  };
}

function spotKey(spot: ServiceSpotRef): string {
  return `${spot.spotId}\0${spot.generation}`;
}

function directSpotKey(spotId: string): string {
  return spotId;
}

function relocatedOwnerKey(kind: ServiceRelocatedOwner['kind'], id: string): string {
  return `${kind}\0${id}`;
}

function sameActorRef(left: ServiceActorRef, right: ServiceActorRef): boolean {
  return (
    routingIdsEqual(left.nodeRid, right.nodeRid) &&
    left.actorId === right.actorId &&
    left.generation === right.generation
  );
}

function sameSpotRef(left: ServiceSpotRef, right: ServiceSpotRef): boolean {
  return left.spotId === right.spotId && left.generation === right.generation;
}

function freezeSpotRoute(route: ServiceSpotRouteFence): ServiceSpotRouteFence {
  return Object.freeze({
    spot: Object.freeze({ ...route.spot }),
    targetNodeRid: route.targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  });
}

function freezeDirectSpotRoute(route: ServiceDirectSpotRouteFence): ServiceDirectSpotRouteFence {
  return Object.freeze({
    ...freezeSpotRoute(route),
    ownerLeaseGeneration: route.ownerLeaseGeneration,
    storeVersion: route.storeVersion
  });
}

function holdSpotMessage(
  state: ServiceSpotMessageFollowState,
  record: ServiceSpotMessageFollowRecord
): void {
  state.queued.push(record);
  state.queuedCount += 1;
  state.queuedBytes += record.bytes;
}

function shareIngressOwnership(record: RawServiceIngressRecord): RawServiceIngressRecord {
  // Raw binding ingress already owns stable Buffer values. Relocation follow
  // queues retain the same record until the route decision completes.
  const applicationJobOwner = requireApplicationJobOwner(record).retain();
  return { ...record, applicationJobOwner };
}

/** Keeps a message until its Spot opens. It already counts as a waiting job of the host. */
function keepWaitingIngress(record: RawServiceIngressRecord): RawServiceIngressRecord {
  const owned = shareIngressOwnership(record);
  owned.applicationJobOwner!.countWaiting();
  return owned;
}

function requireApplicationJobOwner(
  record: Pick<RawServiceIngressRecord, 'applicationJobOwner'>
): NonNullable<RawServiceIngressRecord['applicationJobOwner']> {
  if (record.applicationJobOwner === undefined) {
    throw new Error('Service ingress requires the host Application Job Queue owner.');
  }
  return record.applicationJobOwner;
}

function statefulCorrelation(record: ServiceStatefulWireRecord): bigint | undefined {
  if (record.kind === 'actorDestroy') return undefined;
  if ('correlation' in record) return record.correlation;
  return record.kind === 'instanceSpot' && record.operationKind === 'request'
    ? record.replyRouteId
    : undefined;
}

function sameInstanceRoute(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return sameInstanceOwnerIdentity(left, right) && left.storeVersion === right.storeVersion;
}

function sameInstanceOwnerIdentity(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return (
    sameInstanceApplicationOwner(left, right) &&
    left.objectGeneration === right.objectGeneration &&
    left.authorityOwnerGeneration === right.authorityOwnerGeneration
  );
}

function sameInstanceApplicationOwner(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return sameInstanceOwnerLifecycle(left, right) && left.leaseGeneration === right.leaseGeneration;
}

function sameInstanceOwnerLifecycle(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return (
    routingIdsEqual(left.targetNodeRid, right.targetNodeRid) &&
    left.targetNodeGeneration === right.targetNodeGeneration &&
    left.targetSpotId === right.targetSpotId &&
    left.ownerId === right.ownerId
  );
}

function nextSpotMessageFollowHop(hop: number): number | undefined {
  return hop < 8 ? hop + 1 : undefined;
}

function instanceSpotFollowUnavailable(spotId: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.SpotMoving,
    `Instance Spot '${spotId}' has no available Message Follow route.`
  );
}

export function instanceRouteFromAuthority(
  spotId: string,
  authority: Pick<
    ZLinkAuthoritySnapshot,
    | 'allocation'
    | 'objectGeneration'
    | 'authorityOwnerGeneration'
    | 'ownerId'
    | 'ownerLeaseGeneration'
    | 'storeVersion'
  >
): ServiceInstanceRouteFence {
  return {
    targetSpotId: spotId,
    objectGeneration: authority.objectGeneration,
    targetNodeRid: toBackendRoutingId(authority.allocation.descriptor.rid),
    targetNodeGeneration: authority.allocation.descriptorLifecycleGeneration,
    ownerId: authority.ownerId,
    authorityOwnerGeneration: authority.authorityOwnerGeneration,
    leaseGeneration: authority.ownerLeaseGeneration,
    storeVersion: authority.storeVersion.value
  };
}

function instanceRouteAsDirectRoute(route: ServiceInstanceRouteFence): ServiceDirectSpotRouteFence {
  return {
    spot: {
      spotId: route.targetSpotId,
      generation: route.objectGeneration
    },
    targetNodeRid: route.targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.leaseGeneration,
    storeVersion: route.storeVersion
  };
}

function sameDirectSpotRoute(
  left: ServiceDirectSpotRouteFence,
  right: ServiceDirectSpotRouteFence
): boolean {
  return sameDirectSpotRouteIdentity(left, right) && left.storeVersion === right.storeVersion;
}

function messageFollowSpotRoute(
  route: ServiceDirectSpotRouteFence
): Extract<ServiceMessageFollowRoute, { readonly kind: 'spot' }> {
  return {
    kind: 'spot',
    spot: route.spot,
    targetNodeRid: route.targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  };
}

function spotMessageFollowSuppressionFence(
  objectKind: 'userSpot' | 'instanceSpot',
  source: ServiceDirectSpotRouteFence,
  target: ServiceDirectSpotRouteFence
): MessageFollowSuppressionFence {
  return Object.freeze({
    objectKind,
    logicalObjectId: source.spot.spotId,
    objectGeneration: source.spot.generation.toString(),
    sourceNodeRid: source.targetNodeRid,
    sourceNodeGeneration: source.targetNodeGeneration.toString(),
    sourceAuthorityOwnerGeneration: source.authorityOwnerGeneration.toString(),
    sourceOwnerLeaseGeneration: source.ownerLeaseGeneration.toString(),
    targetNodeRid: target.targetNodeRid,
    targetNodeGeneration: target.targetNodeGeneration.toString(),
    targetAuthorityOwnerGeneration: target.authorityOwnerGeneration.toString(),
    targetOwnerLeaseGeneration: target.ownerLeaseGeneration.toString()
  });
}

function sameMessageFollowSpotSource(
  current: ServiceDirectSpotRouteFence,
  source: Extract<ServiceMessageFollowRoute, { readonly kind: 'spot' }>
): boolean {
  return (
    current.spot.spotId === source.spot.spotId &&
    current.spot.generation === source.spot.generation &&
    routingIdsEqual(current.targetNodeRid, source.targetNodeRid) &&
    current.targetNodeGeneration === source.targetNodeGeneration &&
    current.authorityOwnerGeneration === source.authorityOwnerGeneration &&
    current.ownerLeaseGeneration === source.ownerLeaseGeneration
  );
}

function sameDirectSpotRouteIdentity(
  left: ServiceSpotRouteFence,
  right: ServiceSpotRouteFence
): boolean {
  return (
    sameSpotRef(left.spot, right.spot) &&
    routingIdsEqual(left.targetNodeRid, right.targetNodeRid) &&
    left.targetNodeGeneration === right.targetNodeGeneration &&
    left.authorityOwnerGeneration === right.authorityOwnerGeneration &&
    left.ownerLeaseGeneration === right.ownerLeaseGeneration
  );
}

function routeMatchesLocal(
  route: ServiceInstanceRouteFence,
  spot: ServiceSpotState,
  nodeRid: string,
  nodeGeneration: bigint
): boolean {
  return (
    routingIdsEqual(route.targetNodeRid, nodeRid) &&
    route.targetNodeGeneration === nodeGeneration &&
    route.targetSpotId === spot.ref.spotId &&
    route.objectGeneration === spot.ref.generation &&
    route.authorityOwnerGeneration === spot.authorityOwnerGeneration
  );
}

function admitParticipant(
  participant: InstanceActivationParticipant,
  stableType: string,
  activation: ServiceInstanceActivation
): void {
  try {
    if (participant.stableType !== undefined && participant.stableType !== stableType) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.TypeMismatch,
        'Instance Spot type does not match.'
      );
    }
    participant.admit(activation);
    participant.resolve();
  } catch (error) {
    participant.reject(error);
  }
}

function instanceOperationKey(
  record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>
): string {
  return (
    `${routingIdKey(record.sourceNodeRid)}\0${record.sourceNodeGeneration}\0` +
    `${record.operation.high}\0${record.operation.low}`
  );
}

function subscriptionKey(channelName: string, topicFilter: string): string {
  if (channelName.length === 0 || topicFilter.length === 0) {
    throw new TypeError('Channel name and topic filter must be non-empty.');
  }
  return `${channelName}\0${topicFilter}`;
}

function topicMatches(filter: string, topic: string): boolean {
  if (filter === '*' || filter === '#') return true;
  if (filter.endsWith('*')) return topic.startsWith(filter.slice(0, -1));
  return filter === topic;
}

function emptyPayload(): ServiceApplicationPayload {
  return {
    packetName: 'ZLinkFrameworkEmpty',
    contentType: ZlinkStreamContentType.Raw,
    payload: Buffer.alloc(0)
  };
}

function copyRetainedServiceFrames(parts: readonly (Uint8Array | RecordPayloadWriter)[]): Buffer[] {
  return parts.map((part) => {
    if (part instanceof Uint8Array) return copyPayloadBytes(part);
    const bytes = Buffer.allocUnsafeSlow(part.byteLength);
    part.writeTo(bytes, 0);
    return bytes;
  });
}

function payloadView(payload: Uint8Array): Buffer {
  return Buffer.isBuffer(payload)
    ? payload
    : Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
}

function statefulIngressBody(ingress: Pick<RawServiceIngressRecord, 'wire'>): ServiceWireValue {
  return (ingress.wire[ingress.wire.command as string] ?? {}) as ServiceWireValue;
}

function statefulIngressMetadata(
  ingress: Pick<RawServiceIngressRecord, 'wire'>
): ServiceMetadataWire | undefined {
  return statefulIngressBody(ingress).metadata as ServiceMetadataWire | undefined;
}

export function statefulMailboxData(
  record: ServiceMailboxRecord
): ServiceStatefulMailboxData | undefined {
  return record.stateful as ServiceStatefulMailboxData | undefined;
}

function acceptsStatefulIngress(command: number): boolean {
  // These frozen relocation controls overlap the legacy stateful command
  // number range (30-34). They are bare infrastructure records and must
  // fall through to RawServiceMeshRuntime's relocation ingress instead of
  // being decoded as stateful actor/spot work.
  if (
    command === M6bServiceWireCommand.actorLeft ||
    command === M6bServiceWireCommand.relocationReady ||
    command === M6bServiceWireCommand.relocationData ||
    command === M6bServiceWireCommand.relocationCutover
  ) {
    return false;
  }
  if (command === M6bServiceWireCommand.replyRelay) return true;
  if (
    command < M6bServiceWireCommand.spotSend ||
    (command > M6bServiceWireCommand.instanceSpot &&
      command !== M6bServiceWireCommand.userSpotCreate &&
      command !== M6bServiceWireCommand.userSpotClose &&
      command !== M6bServiceWireCommand.actorCreate &&
      command !== M6bServiceWireCommand.messageFollow &&
      command !== M6bServiceWireCommand.instanceSpotFollow &&
      command !== M6bServiceWireCommand.boundSessionReplaced &&
      command !== M6bServiceWireCommand.boundSessionReply &&
      command !== M6bServiceWireCommand.boundSessionClose &&
      command !== M6bServiceWireCommand.boundSessionUnbound)
  ) {
    return false;
  }
  return true;
}
