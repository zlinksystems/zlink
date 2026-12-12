import { submitResultReason } from '../messaging/submission-result';
import type { ApplicationIngressRecordOwner } from '../application-jobs/application-ingress-record-owner';
import { scheduleDeadline } from '../execution/deadline-timer';
import { ZLinkStateLane, startOutsideStateLane } from '../execution/state-lane';
import { requestTerminalError } from '../messaging/request-deadline';
import type { PendingOperation } from './operation-registry';
import type { RequestRuntime } from './request-runtime';
import { inspectRuntime } from '../internal-observation';
import { awaitWithAbort, isAbortError } from '../abort';
import { decodeChannelHeader } from '../channels/channel-envelope';
import { ZLinkBufferMessage } from '../backend/runtime-message';
import { decodeStreamHeader } from '../streams/protocol';
import { createInboundFlow } from '../diagnostics/flow-context';
import {
  dispatchErrorDetails,
  dispatchReasonFromError
} from '../diagnostics/dispatch-error-details';
import { encodeBoundSessionCloseCommand } from '../protocol/service_wire_codec.generated';
import { decodeRoutingId, encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { AsyncLocalStorage } from 'node:async_hooks';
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
  isZLinkBackendResultError
} from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels/dispatch-error-reporter';
import { flowIfEnabled, traceSessionBindingControlDrop } from '../diagnostics/message-flow';
import { captureZLinkExecutionTurn } from '../execution';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  internalFrameworkWireReply,
  translateWireReplyDecodeError
} from '../framework-errors-internal';
import {
  decodeActorJoin28,
  encodeActorJoin28,
  type ActorJoin28
} from '../protocol/service_wire_pilot_codec.generated';
import { canonicalActorJoinHandoffId, routingIdBytes } from './actor-join-recovery-codec';
import { OperationCancelledError, OperationRegistry } from './operation-registry';
import {
  MessageFollowSuppressionRegistry,
  type MessageFollowSuppressionFence
} from './message-follow-suppression-registry';
import { ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE } from './operation-identity';
import type {
  RawServiceIngressRecord,
  RawServiceMeshRuntime,
  RawServicePumpResult
} from './raw-service-mesh-runtime';
import type { ServiceInstanceActivationRecoveryEnvelope } from './service-instance-activation-recovery-codec';
import type { ServiceMailboxRecord } from './service-mailbox';
import { validateServiceMetadataFrame } from './service-metadata-codec';
import {
  ActorLifecycleKind,
  OperationKind,
  ReceiveKind,
  type ActorControlPayload,
  type ActorJoinCompletionPayload,
  type ActorLocation,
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
  M6bServiceWireFlag,
  decodeStatefulHeader,
  decodeStatefulReply,
  encodeActorCreateHeader,
  encodeActorDestroyHeader,
  encodeActorHeader,
  encodeActorLookupHeader,
  encodeBoundSessionBindHeader,
  encodeBoundSessionReplacedHeader,
  encodeBoundSessionSendRecord,
  encodeInstanceSpotActivationHeader,
  encodeInstanceSpotFollow,
  freezeReadyInstanceSpot,
  type ServiceReadyInstanceRecord,
  type ServiceWireFrozenRecord,
  type ServiceWireOperationId,
  encodeInstanceSpotHeader,
  encodeLogicalMulticastHeader,
  encodeMessageFollowHeader,
  encodeSpotHeader,
  encodeStatefulReply,
  encodeUserSpotCloseHeader,
  encodeUserSpotCreateHeader,
  sessionBindingFromWire,
  type ServiceActorCreateRecord,
  type ServiceActorRouteFence,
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
  SERVICE_WIRE_COMMAND_OFFSET,
  SERVICE_WIRE_FLAGS_OFFSET
} from './service-wire-binary-primitives';
import {
  SERVICE_WIRE_MAGIC,
  SERVICE_WIRE_MAJOR,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
} from './service-wire-constants.generated';
import { copyPayloadBytes } from '../../contracts/Common/payload-slab';
import {
  ServiceWireProtocolError,
  decodeApplicationPayload,
  decodeApplicationPayloadView,
  decodeMultipartApplicationParts,
  encodeApplicationPayload,
  encodeMultipartPayload,
  encodeOwnedApplicationPayload,
  type ServiceApplicationPayload
} from './service-wire-m6a-codec';

const SPOT_MOVING = 34;
const USER_SPOT_OPERATION_CAPACITY = 65_536;
const USER_SPOT_OPERATION_REPLAY_RETENTION_MS = 5 * 60_000;
const ACTOR_ROUTE_NOT_FOUND = 1;

export interface ServiceSpotMessageFollowSeal {
  readonly key: string;
  readonly serial: bigint;
}

type ServiceSpotMessageFollowWire =
  | Extract<ServiceStatefulWireRecord, { kind: 'spotSend' | 'spotRequest' }>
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
  queuedCount: number;
  queuedBytes: number;
  target?: ServiceDirectSpotRouteFence & { readonly ownerId?: string };
  suppressionFence?: MessageFollowSuppressionFence;
  expiresAtMs?: number;
  draining: boolean;
}

export interface ServiceStatefulResult {
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly cause?: unknown;
  readonly failureMessage?: string;
  readonly payload?: ServiceApplicationPayload;
  readonly kindData?: ReceiveKindData;
  readonly applicationMetadata?: Buffer;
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
  readonly applicationMetadata?: Buffer;
  readonly messageFollowOrigin?: import('./service-runtime-contracts').ZLinkMessageFollowOrigin;
  readonly spotTargetAdmission?: ServiceSpotTargetAdmission;
  /** Prevents a local lifecycle callback from publishing after its operation ended. */
  readonly isPending?: () => boolean;
  /** Carries the local operation deadline into the lifecycle dispatch lane. */
  readonly deadlineUnixMs?: bigint;
  readonly activationRecord?: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>;
  readonly onTerminalCompletion?: () => void | Promise<void>;
  readonly onHandlerTurnStarted?: () => void;
  /** Decoded only by the canonical command-28 generator path. */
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
  readonly activation: import('../spots/spot-activation-state').ZLinkSpotActivation;
  readonly confirmed: Promise<boolean>;
  readonly preparePermit?: (
    signal: AbortSignal
  ) => Promise<import('../application-jobs/contracts').ApplicationJobPermitPort>;
}

export type ServiceRelocationRequest =
  | { readonly kind: 'actor'; readonly target: ServiceActorRouteFence }
  | { readonly kind: 'spot' | 'instanceSpot'; readonly target: ServiceSpotRouteFence };

type ServiceRelocationSpotAdmission = Pick<ServiceSpotTargetAdmission, 'activation'> & {
  confirm(signal?: AbortSignal): Promise<boolean>;
};

export type ServiceRelocationRequestAdmission =
  | { readonly kind: 'actor'; readonly route: ServiceRelocationActorIngressRouter }
  | (ServiceRelocationSpotAdmission & { readonly kind: 'spot' })
  | (ServiceRelocationSpotAdmission & {
      readonly kind: 'instanceSpot';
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
export interface ServiceSessionOwnerIdentity {
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
}

/**
 * The receiving Session owner compares the identity carried by command 42,
 * 51 or 54 with its current values exactly (§4).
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
    fence.sessionOwnerLeaseGeneration === local.leaseGeneration
  );
}

export interface ServiceSessionDelivery {
  readonly egress: ZLinkStateLane;
  readonly streamOwner?: AbortSignal;
  readonly binding: ServiceSessionBinding;
  /**
   * Delivers the decoded application payload after the binding fence has
   * been validated. The stream adapter owns multipart decoding at that point.
   */
  readonly deliver: (
    sessionRid: string,
    payload: Uint8Array,
    unreliableChannel?: number
  ) => Promise<boolean>;
  readonly close?: () => Promise<void>;
  /** Enqueues the replacement lifecycle callback on the owning STREAM session. */
  readonly onBindingReplaced?: (
    actorId: string,
    retiredSession: ServiceRetiredBoundSessionRouteFence,
    actor: ServiceActorRef
  ) => void;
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

export interface ServicePendingInstanceActivation {
  readonly reservationId: string;
  readonly storeVersion: string;
  readonly objectGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly meshName: string;
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
  readonly requestReference: string;
  readonly requestSha256: Uint8Array;
  readonly requestEncodedSize: bigint;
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
 * ingress retains the envelope and resumes activation after each Store
 * operation completes; the binding callback itself never blocks.
 */
export interface ServiceAsyncInstanceActivationAuthority {
  read(
    target: ServiceInstanceActivationTarget,
    instanceIntent?: true,
    activation?: ServiceInstanceActivationRecoveryEnvelope,
    acceptsLocal?: (route: ServiceInstanceRouteFence) => boolean
  ): Promise<ServiceInstanceAuthorityRead>;
  reserve(
    activation: Omit<ServiceInstanceActivationRecoveryEnvelope, 'targetMeshName'>,
    signal?: AbortSignal
  ): Promise<ServiceInstanceAuthorityReserve>;
  resume(
    target: ServiceInstanceActivationTarget,
    pending: ServicePendingInstanceActivation
  ): Promise<ServiceInstanceActivationReservation>;
  commit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState,
    deadlineUnixMs?: bigint
  ): Promise<{ readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence }>;
  complete(
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence
  ): Promise<ServiceInstanceRouteFence>;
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
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult>;
  close(
    record: ServiceUserSpotCloseRecord,
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult>;
  destroyActor?(fence: ServiceActorRouteFence): void;
  createActor?(
    record: ServiceActorCreateRecord,
    signal: AbortSignal
  ): Promise<ServiceUserSpotOperationResult>;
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
  private relocationRequestAdmission?: ServiceRelocationRequestAdmissionResolver;
  private actorMessageFollowResolver?: (fence: ServiceActorRouteFence) => boolean;

  readonly operations: ServiceTerminalOperationRegistry<
    ServiceStatefulResult,
    ServiceWireOperationId
  >;
  private readonly sessionDeliveries = new Map<string, ServiceSessionDelivery>();
  /**
   * A local Actor owner can replace its own session binding before the
   * replacement notice is looped back through ingress. Retain that exact old
   * delivery until the old session performs its normal close cleanup.
   */
  private readonly retiredSessionDeliveries = new Map<string, ServiceSessionDelivery>();
  private readonly appliedReplacementNotices = new Set<string>();
  private readonly subscriptions = new Map<string, Set<string>>();
  private readonly instanceIntents = new Map<string, ServiceInstanceIntent>();
  private readonly admittedInstanceOperations = new Map<string, bigint>();
  private readonly pendingInstanceAuthorityTerminals = new Map<string, number>();
  private readonly instanceApplicationWaiters = new Map<string, Set<() => void>>();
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
  private readonly pendingInstanceActivations = new Map<
    string,
    Promise<{
      readonly spot: Pick<ServiceSpotState, 'ref'>;
      readonly route: ServiceInstanceRouteFence;
      readonly stableType: string;
    }>
  >();
  private closed = false;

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

  /** §4: this host's Session owner identity, taken from its own descriptor. */
  private localSessionOwner(): ServiceSessionOwnerIdentity | undefined {
    const token = this.sessionOwnerDescriptors?.local();
    return token === undefined
      ? undefined
      : {
          nodeRid: this.nodeRid,
          nodeGeneration: this.nodeGeneration,
          ownerId: token.ownerId,
          leaseGeneration: token.leaseGeneration
        };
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

  createSpot(
    routingId?: string,
    kind: 'user' | 'instance' = 'user',
    stableType = kind
  ): ServiceSpotState {
    this.requireOpen();
    return this.registry.createSpot(
      routingId ?? `spot-${this.nodeRid}-${this.nextSpotId++}`,
      kind,
      stableType
    );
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
      actor.ref.nodeRid !== actorRef.nodeRid
    ) {
      throw new ServiceStaleGenerationError('actor', actorRef.actorId);
    }
    const current = this.registry.binding(actor.ref);
    if (
      current?.bindingGeneration === bindingGeneration &&
      current.sessionOwnerNodeRid === sessionNodeRid &&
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

  registerInstanceIntent(
    instanceType: string,
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): void {
    if (
      route.targetNodeRid !== this.nodeRid ||
      route.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', route.targetSpotId);
    }
    const current = this.instanceIntents.get(route.targetSpotId);
    if (current !== undefined) {
      if (current.instanceType === instanceType && sameInstanceRoute(current.route, route)) {
        return;
      }
      if (!matchesExpectedInstanceRoute(current.route, expectedCurrentRoute)) return;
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
        if (!sameInstanceOwnerIdentity(current.route, route)) {
          throw new ServiceStaleGenerationError('spot', route.targetSpotId);
        }
        if (current.route.storeVersion === route.storeVersion) {
          throw new ServiceStaleGenerationError('spot', route.targetSpotId);
        }
      }
    } else if (!matchesExpectedInstanceRoute(undefined, expectedCurrentRoute)) {
      return;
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
    request: Omit<ServiceUserSpotCreateRecord, 'kind' | 'correlation' | 'operation'>,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    const correlation = this.nextObjectOperationCorrelation++;
    const operation = {
      high: this.nodeGeneration,
      low: correlation
    };
    return this.requestUserSpotOperation(
      targetNodeRid,
      encodeUserSpotCreateHeader({
        ...request,
        sourceNodeRid: this.nodeRid,
        sourceNodeGeneration: this.nodeGeneration,
        correlation,
        operation
      }),
      correlation,
      'userSpotCreate',
      timeoutMs,
      request.reservation.targetNodeGeneration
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
      encodeUserSpotCloseHeader({
        ...request,
        sourceNodeRid: this.nodeRid,
        sourceNodeGeneration: this.nodeGeneration,
        correlation,
        operation
      }),
      correlation,
      'userSpotClose',
      timeoutMs,
      request.target.targetNodeGeneration
    );
  }

  requestActorCreate(
    targetNodeRid: string,
    request: Omit<ServiceActorCreateRecord, 'kind' | 'correlation'>,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    const correlation = this.nextObjectOperationCorrelation++;
    return this.requestUserSpotOperation(
      targetNodeRid,
      encodeActorCreateHeader({
        ...request,
        sourceNodeRid: this.nodeRid,
        sourceNodeGeneration: this.nodeGeneration,
        correlation,
        operation: request.operation
      }),
      correlation,
      'actorCreate',
      timeoutMs,
      request.reservation.targetNodeGeneration
    );
  }

  async recoverInstanceActivation(
    envelope: ServiceInstanceActivationRecoveryEnvelope,
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<boolean> {
    const target = envelope.target;
    if (
      !matchesExpectedInstanceRoute(
        this.instanceIntents.get(target.targetSpotId)?.route,
        expectedCurrentRoute
      )
    )
      return false;
    if (
      target.targetNodeRid !== this.nodeRid ||
      target.targetNodeGeneration !== this.nodeGeneration ||
      target.targetSpotId !== route.targetSpotId ||
      route.targetNodeRid !== this.nodeRid ||
      route.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const authority = this.asyncInstanceAuthority;
    if (authority === undefined) {
      throw new Error('Async Instance activation authority is not registered.');
    }
    await this.instanceApplicationLifecycle?.materialize(target, route.objectGeneration);
    return this.finishRecoveredInstanceActivation(envelope, route, expectedCurrentRoute);
  }

  private async finishRecoveredInstanceActivation(
    envelope: ServiceInstanceActivationRecoveryEnvelope,
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<boolean> {
    const target = envelope.target;
    const spot =
      this.registry.spot(target.targetSpotId) ??
      this.registry.restoreSpot(
        {
          spotId: target.targetSpotId,
          generation: route.objectGeneration
        },
        'instance',
        target.stableType,
        route.authorityOwnerGeneration
      );
    if (
      spot.kind !== 'instance' ||
      spot.stableType !== target.stableType ||
      spot.ref.generation !== route.objectGeneration ||
      spot.authorityOwnerGeneration !== route.authorityOwnerGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    if (
      !matchesExpectedInstanceRoute(
        this.instanceIntents.get(target.targetSpotId)?.route,
        expectedCurrentRoute
      )
    )
      return false;
    this.publishCommittedInstanceRoute(target.stableType, route, expectedCurrentRoute);
    const record = {
      kind: 'instanceSpot' as const,
      activation: 'missing' as const,
      target: { ...target, targetMeshName: envelope.targetMeshName },
      sourceNodeGeneration: envelope.sourceNodeGeneration,
      sourceNodeRid: envelope.sourceNodeRid,
      ...(envelope.sourceSpotId === undefined ? {} : { sourceSpotId: envelope.sourceSpotId }),
      operationKind: envelope.operationKind,
      operation: envelope.operation,
      deadlineUnixMs: envelope.deadlineUnixMs,
      ...(envelope.replyRouteId === undefined ? {} : { replyRouteId: envelope.replyRouteId })
    };
    const applicationJobOwner = await this.raw.reserveLocalIngress();
    const terminal = this.activationTerminalCompletion(target, route);
    try {
      const admitted = this.enqueueActivatedInstanceSpot(
        {
          command: M6bServiceWireCommand.instanceSpot,
          flags: envelope.metadataFrame === undefined ? 0 : M6bServiceWireFlag.metadata,
          sourceRoutingId: envelope.sourceNodeRid,
          sourceNodeGeneration: envelope.sourceNodeGeneration,
          parts: [
            encodeInstanceSpotActivationHeader(
              record.target,
              envelope.sourceNodeGeneration,
              envelope.sourceNodeRid,
              envelope.sourceSpotId,
              envelope.operationKind,
              envelope.operation,
              envelope.deadlineUnixMs,
              envelope.replyRouteId,
              envelope.metadataFrame !== undefined
            )
          ],
          applicationJobOwner
        },
        record,
        Buffer.from(envelope.applicationPayloadFrame),
        spot,
        undefined,
        terminal.onTerminalCompletion,
        envelope.metadataFrame === undefined
          ? undefined
          : validateServiceMetadataFrame(envelope.metadataFrame),
        terminal.onHandlerTurnStarted,
        this.instanceApplicationTarget(record, route.objectGeneration)
      );
      if (admitted !== 'application') {
        throw new Error('Recovered Instance activation was not admitted to the local queue.');
      }
      return true;
    } finally {
      applicationJobOwner.close();
    }
  }

  async recoverPendingInstanceActivation(
    envelope: ServiceInstanceActivationRecoveryEnvelope,
    pending: ServicePendingInstanceActivation,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<boolean> {
    const target = envelope.target;
    if (
      !matchesExpectedInstanceRoute(
        this.instanceIntents.get(target.targetSpotId)?.route,
        expectedCurrentRoute
      )
    )
      return false;
    if (
      target.targetNodeRid !== this.nodeRid ||
      target.targetNodeGeneration !== this.nodeGeneration ||
      pending.nodeRid !== this.nodeRid ||
      pending.nodeGeneration !== this.nodeGeneration ||
      pending.meshName !== envelope.targetMeshName
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const authority = this.asyncInstanceAuthority;
    if (authority === undefined) {
      throw new Error('Async Instance activation authority is not registered.');
    }
    const reservation = await authority.resume(target, pending);
    await this.instanceApplicationLifecycle?.materialize(target, pending.objectGeneration);
    const spot = this.registry.restoreSpot(
      {
        spotId: target.targetSpotId,
        generation: pending.objectGeneration
      },
      'instance',
      target.stableType,
      pending.authorityOwnerGeneration
    );
    const committed = await authority.commit(target, reservation, spot);
    if (committed.kind !== 'committed') {
      this.registry.closeSpot(spot.ref);
      throw activationRefused();
    }
    return this.finishRecoveredInstanceActivation(envelope, committed.route, expectedCurrentRoute);
  }

  async completeRecoveredInstanceActivation(
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<ServiceInstanceRouteFence | undefined> {
    if (
      !matchesExpectedInstanceRoute(
        this.instanceIntents.get(target.targetSpotId)?.route,
        expectedCurrentRoute
      )
    )
      return undefined;
    const authority = this.asyncInstanceAuthority;
    if (authority === undefined) {
      throw new Error('Async Instance activation authority is not registered.');
    }
    const released = await authority.complete(target, route);
    const currentRoute = this.instanceIntents.get(target.targetSpotId)?.route;
    if (!matchesExpectedInstanceRoute(currentRoute, expectedCurrentRoute)) return undefined;
    if (currentRoute !== undefined && !sameInstanceRoute(currentRoute, route)) return undefined;
    const authorityReleased =
      (await this.instanceApplicationLifecycle?.completeTerminal({
        targetSpotId: target.targetSpotId,
        stableType: target.stableType,
        objectGeneration: route.objectGeneration
      })) ?? false;
    if (!authorityReleased) {
      if (currentRoute === undefined) {
        this.publishCommittedInstanceRoute(target.stableType, released, null);
      } else if (!this.replaceCommittedInstanceRoute(target.stableType, route, released)) {
        return undefined;
      }
    } else {
      this.forgetClosedInstanceRoute(released);
    }
    return released;
  }

  /** Resolves once every first terminal record of an activated Instance message is durable. */
  waitForInstanceApplicationQuiescence(spotId: string, signal?: AbortSignal): Promise<void> {
    const key = String(spotId);
    if ((this.pendingInstanceAuthorityTerminals.get(key) ?? 0) === 0) {
      return Promise.resolve();
    }
    if (signal?.aborted === true) {
      return Promise.reject(signal.reason);
    }
    return new Promise<void>((resolve, reject) => {
      const waiters = this.instanceApplicationWaiters.get(key) ?? new Set<() => void>();
      this.instanceApplicationWaiters.set(key, waiters);
      const complete = () => {
        signal?.removeEventListener('abort', abort);
        resolve();
      };
      const abort = () => {
        waiters.delete(complete);
        if (waiters.size === 0) this.instanceApplicationWaiters.delete(key);
        reject(signal?.reason);
      };
      waiters.add(complete);
      signal?.addEventListener('abort', abort, { once: true });
    });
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

  rememberSpotRoute(
    route: ServiceDirectSpotRouteFence,
    expectedCurrentRoute?: ServiceDirectSpotRouteFence | null
  ): void {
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
    if (
      expectedCurrentRoute !== undefined &&
      !matchesExpectedDirectSpotRoute(current, expectedCurrentRoute)
    )
      return;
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
        // StoreVersion is the mutable CAS fence for the same object and
        // owner. A Preserve or membership update can advance it without
        // changing the route identity. Keep the exact fence used by the
        // latest authority projection instead of treating that update as a
        // new object generation.
        if (sameDirectSpotOwnerIdentity(current, route)) {
          const next = freezeDirectSpotRoute(route);
          this.directSpotRoutes.set(key, next);
          this.spotRoutes.set(spotKey(route.spot), next);
          return;
        }
        throw new ServiceStaleGenerationError('spot', route.spot.spotId);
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
    signal?: AbortSignal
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
      source.targetNodeRid !== this.nodeRid ||
      source.targetNodeGeneration !== this.nodeGeneration
    ) {
      return undefined;
    }
    const key = spotKey(source.spot);
    if (this.spotMessageFollow.has(key)) return undefined;
    const sourceSpot = this.registry.requireSpot(source.spot);
    const seal = Object.freeze({ key, serial: this.nextMessageFollowSerial++ });
    this.spotMessageFollow.set(key, {
      seal,
      objectKind: sourceSpot.kind === 'user' ? 'userSpot' : 'instanceSpot',
      source: freezeDirectSpotRoute(source),
      queued: [],
      queuedHead: 0,
      frozenCount: 0,
      queuedCount: 0,
      queuedBytes: 0,
      draining: false
    });
    return seal;
  }

  async freezeSpotRelocationIngress(
    seal: ServiceSpotMessageFollowSeal
  ): Promise<readonly ServiceWireFrozenRecord[]> {
    const state = this.exactSpotMessageFollow(seal);
    if (state === undefined || state.target !== undefined) {
      throw new Error('Spot relocation ingress seal is stale.');
    }
    if (state.objectKind !== 'instanceSpot') return [];
    const end = state.queued.length;
    const records: ServiceWireFrozenRecord[] = [];
    // Snapshot the range before resolving requester authority. Ingress admitted
    // during that lookup belongs to the following range, in arrival order.
    for (let index = state.frozenCount; index < end; index++) {
      const { ingress, wire } = state.queued[index]!;
      if (wire.kind !== 'instanceSpot') continue;
      const pendingSource = this.acceptRequestSource(ingress);
      if (pendingSource !== undefined) await pendingSource;
      const source = ingress.requestSource;
      if (source === undefined) throw requestSourceUnavailable(ingress.sourceRoutingId);
      const metadata = (ingress.flags & M6bServiceWireFlag.metadata) !== 0;
      records.push(
        freezeReadyInstanceSpot(
          source,
          wire,
          ingress.parts[metadata ? 2 : 1]!,
          metadata ? ingress.parts[1] : undefined
        )
      );
    }
    state.frozenCount = end;
    return records;
  }

  abortSpotMessageFollowIngress(seal: ServiceSpotMessageFollowSeal): boolean {
    const state = this.exactSpotMessageFollow(seal);
    if (state === undefined || state.target !== undefined) return false;
    this.removeSpotMessageFollow(state);
    try {
      while (state.queuedCount > 0) {
        const record = this.peekSpotMessageFollow(state)!;
        const result = this.restoreSpotMessageFollowRecord(record);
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
        target.targetNodeRid === this.nodeRid)
    ) {
      throw new ServiceStaleGenerationError('spot', state.source.spot.spotId);
    }
    this.forgetSpotRoute(state.source.spot, state.source.authorityOwnerGeneration);
    if (state.objectKind === 'instanceSpot') {
      this.forgetInstanceIntent(
        state.source.spot.spotId,
        state.source.spot.generation,
        state.source.authorityOwnerGeneration
      );
    }
    if (target === null) {
      this.failExpiredSpotMessageFollow(state);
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
    if (durationMs === 0) this.removeSpotMessageFollow(state);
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
  }

  async publishLogicalMulticast(
    channelName: string,
    topic: string,
    payload: ServiceApplicationPayload,
    sourceSpotId = this.nodeRid
  ): Promise<void> {
    await this.enqueueLogicalMulticast(channelName, topic, sourceSpotId, payload);
    const targets = this.raw.topology
      .peers()
      .filter(
        (peer) =>
          peer.descriptor.channels.some(
            (channel) => channel.name === channelName && channel.weight > 0
          ) && this.raw.isPeerRouteReady(peer.descriptor.nodeRoutingId)
      );
    const header = encodeLogicalMulticastHeader(channelName, topic, sourceSpotId);
    const payloadFrame = encodeApplicationPayload(payload);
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
    payload: ServiceApplicationPayload
  ): Promise<number> {
    const target = requested === undefined ? undefined : this.acceptSpotAuthority(requested);
    if (target === undefined) {
      return SubmitResult.NotFound;
    }
    const header = encodeSpotHeader('spotSend', sourceSpotId, target, undefined, {
      high: this.nodeGeneration,
      low: this.nextMessageFollowOperation++
    });
    return this.submitOneWay(
      target.targetNodeRid,
      [header, encodeApplicationPayload(payload)],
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
      requested?.targetNodeRid === this.nodeRid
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
    const header = encodeSpotHeader('spotRequest', sourceSpotId, target, pending.id, {
      high: this.nodeGeneration,
      low: this.nextMessageFollowOperation++
    });
    this.submitRequest(
      pending,
      target.targetNodeRid,
      target.targetNodeGeneration,
      [header, encodeApplicationPayload(payload)],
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
    payload: ServiceApplicationPayload,
    sourceActor?: ServiceActorRef,
    boundSession?: { readonly sessionRid: string; readonly bindingGeneration: bigint },
    routeFence?: ServiceActorRouteFence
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
            sequence: this.nextSessionSequence++
          },
      { high: this.nodeGeneration, low: this.nextMessageFollowOperation++ }
    );
    return this.submitOneWay(
      target.nodeRid,
      [header, encodeApplicationPayload(payload)],
      route.targetNodeGeneration
    );
  }

  requestToActor(
    target: ServiceActorRef,
    payload: ServiceApplicationPayload,
    timeoutMs: number,
    sourceActor?: ServiceActorRef,
    boundSession?: { readonly sessionRid: string; readonly bindingGeneration: bigint },
    onAdmitted?: () => void,
    routeFence?: ServiceActorRouteFence,
    requestOperation?: PendingOperation<unknown>,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): ServiceStatefulPendingOperation {
    const operation = { high: this.nodeGeneration, low: this.nextMessageFollowOperation++ };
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
    const header = encodeActorHeader(
      'actorRequest',
      route,
      pending.id,
      sourceActor,
      boundSession === undefined
        ? undefined
        : {
            ...boundSession,
            sequence: this.nextSessionSequence++
          },
      operation
    );
    this.submitRequest(
      pending,
      target.nodeRid,
      route.targetNodeGeneration,
      [header, encodeApplicationPayload(payload)],
      timeoutMs,
      'actorRequest',
      undefined,
      onAdmitted,
      receiver
    );
    return pending;
  }

  acceptRelocatedActorTerminal(
    operation: { readonly high: bigint; readonly low: bigint },
    replyRouteId: bigint,
    result: ServiceStatefulResult
  ): 'terminalReceived' | 'alreadyTerminal' | undefined {
    const original = this.operations.context(replyRouteId);
    if (original?.high !== operation.high || original.low !== operation.low) return undefined;
    return this.operations.reply(replyRouteId, result) ? 'terminalReceived' : 'alreadyTerminal';
  }

  async sendToInstanceSpot(
    route: ServiceInstanceRouteFence,
    payload: ServiceApplicationPayload,
    sourceSpotId?: string,
    metadataFrame?: Uint8Array,
    instanceIntent = false
  ): Promise<number> {
    return this.submitOneWay(
      route.targetNodeRid,
      instanceOperationParts(
        [
          encodeInstanceSpotHeader(
            route,
            this.nodeGeneration,
            this.nodeRid,
            sourceSpotId,
            'send',
            { high: 0n, low: 0n },
            undefined,
            metadataFrame !== undefined,
            instanceIntent
          ),
          encodeApplicationPayload(payload)
        ],
        metadataFrame
      )
    );
  }

  async sendToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    payload: ServiceApplicationPayload,
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadataFrame?: Uint8Array
  ): Promise<number> {
    return await this.sendToMissingInstanceSpotFrame(
      target,
      encodeApplicationPayload(payload),
      deadlineUnixMs,
      sourceSpotId,
      metadataFrame
    );
  }

  async sendToMissingInstanceSpotFrame(
    target: ServiceInstanceColdActivationTarget,
    payloadFrame: Buffer,
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadataFrame?: Uint8Array
  ): Promise<number> {
    const operation = { high: this.nodeGeneration, low: this.nextInstanceOperation++ };
    return await this.submitOneWay(
      target.targetNodeRid,
      instanceOperationParts(
        [
          encodeInstanceSpotActivationHeader(
            target,
            this.nodeGeneration,
            this.nodeRid,
            sourceSpotId,
            'send',
            operation,
            deadlineUnixMs,
            undefined,
            metadataFrame !== undefined
          ),
          payloadFrame
        ],
        metadataFrame
      )
    );
  }

  requestToInstanceSpot(
    route: ServiceInstanceRouteFence,
    payload: ServiceApplicationPayload,
    timeoutMs: number,
    sourceSpotId?: string,
    metadataFrame?: Uint8Array,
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
      instanceOperationParts(
        [
          encodeInstanceSpotHeader(
            route,
            this.nodeGeneration,
            this.nodeRid,
            sourceSpotId,
            'request',
            operation,
            pending.id,
            metadataFrame !== undefined,
            instanceIntent
          ),
          encodeApplicationPayload(payload)
        ],
        metadataFrame
      ),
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
    metadataFrame?: Uint8Array,
    requestOperation?: PendingOperation<unknown>
  ): ServiceStatefulPendingOperation {
    const deadlineUnixMs = BigInt(Date.now() + timeoutMs);
    const payloadFrame = encodeApplicationPayload(payload);
    return this.requestToMissingInstanceSpotFrame(
      target,
      payloadFrame,
      deadlineUnixMs,
      sourceSpotId,
      metadataFrame,
      undefined,
      requestOperation
    );
  }

  requestToMissingInstanceSpotFrame(
    target: ServiceInstanceColdActivationTarget,
    payloadFrame: Buffer,
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadataFrame?: Uint8Array,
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
      instanceOperationParts(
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
            metadataFrame !== undefined
          ),
          payloadFrame
        ],
        metadataFrame
      ),
      timeoutMs,
      'instanceSpotRequest',
      undefined,
      onAdmitted
    );
    return pending;
  }

  lookupRemoteActor(
    targetNodeRid: string,
    actorId: string,
    timeoutMs: number
  ): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    this.submitRequest(
      pending,
      targetNodeRid,
      this.raw.peerLifecycleGeneration(targetNodeRid),
      [encodeActorLookupHeader(pending.id, actorId)],
      timeoutMs,
      'actorLookup'
    );
    return pending;
  }

  destroyActor(actor: ServiceActorRef, timeoutMs: number): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    queueMicrotask(() => {
      try {
        this.registry.destroyActor(actor);
        pending.reply({ terminalResult: RequestResult.Ok, failureCode: 0 });
      } catch (error) {
        pending.reply(failure(error));
      }
    });
    return pending;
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
        pending.reply({ terminalResult: RequestResult.Ok, failureCode: 0 });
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
    streamOwner?: AbortSignal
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
      previousBinding.sessionRid === sessionRid &&
      previousBinding.sessionOwnerNodeRid === sessionOwner.nodeRid &&
      previousBinding.sessionOwnerNodeGeneration === sessionOwner.nodeGeneration
        ? previousBinding.bindingGeneration
        : this.nextSessionSequence++;
    const localBinding: ServiceSessionBinding = {
      actor,
      sessionRid,
      sessionOwnerNodeRid: sessionOwner.nodeRid,
      sessionOwnerNodeGeneration: sessionOwner.nodeGeneration,
      sessionOwnerId: sessionOwner.ownerId,
      sessionOwnerLeaseGeneration: sessionOwner.leaseGeneration,
      bindingGeneration: generation,
      membershipEpoch: this.registry.actor(actor.actorId)?.membershipEpoch ?? 1n
    };
    const delivery: Omit<ServiceSessionDelivery, 'egress'> = {
      binding: localBinding,
      streamOwner,
      deliver,
      ...(close === undefined ? {} : { close }),
      ...(onBindingReplaced === undefined ? {} : { onBindingReplaced })
    };
    if (actor.nodeRid === this.nodeRid) {
      void (async () => {
        const applicationJobOwner = await this.raw.reserveLocalIngress();
        try {
          const route =
            actorAuthority === undefined ? this.actorFence(actor) : { actor, ...actorAuthority };
          const accepted = this.acceptSessionBinding(
            {
              command: M6bServiceWireCommand.boundSessionBind,
              flags: 0,
              sourceRoutingId: this.nodeRid,
              sourceNodeGeneration: this.nodeGeneration,
              parts: [],
              applicationJobOwner
            },
            localBinding,
            route,
            (terminalResult, failureCode, binding, tail) => {
              if (terminalResult === RequestResult.Ok && binding !== undefined) {
                this.publishSessionDelivery({ ...delivery, binding });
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
      promise: pending.promise.then((result) => {
        if (result.terminalResult === RequestResult.Ok && result.streamBinding !== undefined) {
          const committed = {
            ...delivery,
            binding: {
              ...delivery.binding,
              bindingGeneration: result.streamBinding.bindingGeneration
            }
          };
          const current = this.sessionDeliveries.get(deliveryKey);
          if (
            current === previousDelivery ||
            current === undefined ||
            (sameSessionOwnerIdentity(current.binding, committed.binding) &&
              current.binding.bindingGeneration < committed.binding.bindingGeneration)
          ) {
            // Publish the exact Location authority used by command 38 in the
            // same Session-owner completion turn as the binding route.
            this.rememberActorRoute({
              ...bindingActorFence,
              authorityOwnerGeneration: result.streamBinding.authorityOwnerGeneration
            });
            this.publishSessionDelivery(committed);
          }
        }
        return result;
      })
    });
  }

  private publishSessionDelivery(delivery: Omit<ServiceSessionDelivery, 'egress'>): void {
    if (this.closed || delivery.streamOwner?.aborted === true) return;
    const key = actorKey(delivery.binding.actor);
    const current = this.sessionDeliveries.get(key);
    if (
      current !== undefined &&
      current.streamOwner === delivery.streamOwner &&
      sameSessionBinding(current.binding, delivery.binding)
    ) {
      this.sessionDeliveries.set(key, { ...delivery, egress: current.egress });
      return;
    }
    if (current !== undefined) {
      this.retireSessionDelivery(current);
      this.retiredSessionDeliveries.set(sessionDeliveryKey(current.binding), current);
    }
    this.sessionDeliveries.set(key, { ...delivery, egress: new ZLinkStateLane() });
  }

  closeSessionEgress(streamOwner?: AbortSignal): void {
    for (const bindings of [this.sessionDeliveries, this.retiredSessionDeliveries]) {
      for (const delivery of bindings.values()) {
        if (streamOwner === undefined || delivery.streamOwner === streamOwner) {
          this.retireSessionDelivery(delivery);
        }
      }
    }
  }

  private retireSessionDelivery(delivery: ServiceSessionDelivery): void {
    const shutdown = this.closed || delivery.streamOwner?.aborted === true;
    delivery.egress.discardPending(() =>
      createInternalFrameworkException(
        shutdown
          ? ZLinkFrameworkInternalErrorKind.RuntimeShutdown
          : ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        shutdown ? 'Session egress is shutting down.' : 'Session binding is no longer current.',
        true
      )
    );
  }

  private enqueueSessionDelivery<T>(
    delivery: ServiceSessionDelivery,
    submit: () => Promise<T>
  ): Promise<T> {
    // This FIFO orders Core submission; transport preparation may consult another owner's lane.
    return delivery.egress.run(() => startOutsideStateLane(submit));
  }

  captureSessionSubmission(
    binding: ServiceSessionBinding
  ): (<T>(submit: () => Promise<T>) => Promise<T>) | undefined {
    const delivery = this.sessionDeliveries.get(actorKey(binding.actor));
    if (delivery === undefined || !sameSessionBinding(delivery.binding, binding)) return undefined;
    return <T>(submit: () => Promise<T>) => this.enqueueSessionDelivery(delivery, submit);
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
    const header = Buffer.from(
      encodeBoundSessionCloseCommand(
        {
          command: 'boundSessionClose',
          flags: 0,
          correlation: pending.id,
          actor: { actorId: actor.actorId, objectGeneration: actor.generation },
          session: {
            sessionOwnerNodeRid: Buffer.from(
              encodeRoutingIdStorageHex(binding.sessionOwnerNodeRid),
              'hex'
            ),
            sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration!,
            sessionOwnerId: binding.sessionOwnerId!,
            sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration!,
            sessionRid: Buffer.from(encodeRoutingIdStorageHex(binding.sessionRid), 'hex'),
            retiredBindingGeneration: expectedBindingGeneration
          }
        },
        {}
      )[0]!
    );
    const reply = routingIdsEqual(binding.sessionOwnerNodeRid, this.nodeRid)
      ? this.requestLocalInfrastructure(header, pending.id, pending)
      : requestDurableService(
          this.raw,
          binding.sessionOwnerNodeRid,
          [header],
          pending,
          'boundSessionClose'
        );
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

  unbindSession(
    sessionRid: string,
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number
  ): ServiceStatefulPendingOperation {
    const pending = this.operations.register(timeoutMs);
    const delivery = this.sessionDeliveries.get(actorKey(actor));
    if (
      delivery === undefined ||
      !routingIdsEqual(delivery.binding.sessionRid, sessionRid) ||
      delivery.binding.bindingGeneration !== expectedBindingGeneration
    ) {
      pending.reply(internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.ActorLocationStale));
      return pending;
    }
    this.retireSessionDelivery(delivery);
    this.sessionDeliveries.delete(actorKey(actor));
    if (actor.nodeRid === this.nodeRid) {
      try {
        this.registry.unbindSession(actor, expectedBindingGeneration);
        pending.reply({ terminalResult: RequestResult.Ok, failureCode: 0 });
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
      'streamUnbind'
    );
    return pending;
  }

  sessionBindings(sessionRid: string): readonly ServiceStreamSessionBinding[] {
    return [...this.sessionDeliveries.values()]
      .map((value) => value.binding)
      .filter((binding) => routingIdsEqual(binding.sessionRid, sessionRid))
      .map((binding) => {
        const owner = requireSessionOwnerIdentity(binding);
        return {
          ...binding,
          sessionOwnerNodeGeneration: owner.nodeGeneration,
          sessionOwnerId: owner.ownerId,
          sessionOwnerLeaseGeneration: owner.leaseGeneration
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

  sendBoundSession(
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    payload: ServiceApplicationPayload,
    unreliableChannel?: number
  ): Promise<number> {
    if (this.closed) return Promise.resolve(SubmitResult.Terminated);
    let binding: ServiceSessionBinding;
    try {
      binding = this.registry.validateBoundSession(actor, expectedBindingGeneration);
    } catch (error) {
      if (error instanceof ServiceStaleGenerationError) {
        return Promise.resolve(SubmitResult.NotConnected);
      }
      throw error;
    }
    if (binding.sessionRid === '') return Promise.resolve(SubmitResult.NotConnected);
    if (routingIdsEqual(binding.sessionOwnerNodeRid, this.nodeRid)) {
      return this.submitCurrentBoundSession(
        actor,
        expectedBindingGeneration,
        payload.payload,
        unreliableChannel,
        undefined
      );
    }
    const actorFence = this.tryActorFence(actor);
    if (actorFence === undefined) return Promise.resolve(SubmitResult.InvalidState);
    const parts = encodeBoundSessionSendRecord(
      actorFence,
      expectedBindingGeneration,
      payload,
      unreliableChannel
    );
    return this.submitRemoteOneWay(binding.sessionOwnerNodeRid, parts, undefined);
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
    this.operations.close();
    this.closeSessionEgress();
    this.sessionDeliveries.clear();
    this.retiredSessionDeliveries.clear();
    this.appliedReplacementNotices.clear();
    this.instanceIntents.clear();
    this.pendingInstanceAuthorityTerminals.clear();
    for (const waiters of this.instanceApplicationWaiters.values()) {
      for (const waiter of waiters) waiter();
    }
    this.instanceApplicationWaiters.clear();
    this.admittedUserSpotOperations.clear();
    this.actorRoutes.clear();
    this.spotRoutes.clear();
    this.directSpotRoutes.clear();
    for (const state of this.spotMessageFollow.values()) {
      while (state.queuedCount > 0) this.takeSpotMessageFollow(state);
    }
    this.spotMessageFollow.clear();
  }

  cancelPendingOperations(reason: unknown): void {
    this.operations.failAll(reason);
  }

  private async ingress(
    record: RawServiceIngressRecord
  ): Promise<RawServicePumpResult | undefined> {
    if (
      record.command === M6bServiceWireCommand.actorDestroy &&
      record.requestSequence !== undefined
    ) {
      return 'dropped';
    }
    if (
      record.command === M6bServiceWireCommand.boundSessionSend &&
      (record.parts.length !== 2 || record.requestSequence !== undefined)
    ) {
      return 'protocolError';
    }
    let decoded: ServiceStatefulWireRecord;
    let canonicalActorJoin: ActorJoin28 | undefined;
    try {
      if (record.command === M6bServiceWireCommand.actorJoin) {
        try {
          canonicalActorJoin = decodeActorJoin28(record.parts);
        } catch {
          return 'protocolError';
        }
        decoded = statefulActorJoinFromCanonical(canonicalActorJoin);
      } else {
        const metadata = (record.flags & M6bServiceWireFlag.metadata) !== 0;
        decoded = decodeStatefulHeader(
          record.parts[0]!,
          record.parts[metadata ? 2 : 1],
          metadata ? record.parts[1] : undefined
        );
      }
      if (
        decoded.kind === 'instanceSpot' &&
        (decoded.operationKind === 'request') !== (record.requestSequence !== undefined)
      ) {
        return 'protocolError';
      }
      const hasPayload = [
        'spotSend',
        'spotRequest',
        'logicalMulticast',
        'actorSend',
        'actorRequest',
        'actorJoin',
        'boundSessionSend'
      ].includes(decoded.kind);
      const instanceMessage =
        decoded.kind === 'instanceSpot' || decoded.kind === 'instanceSpotFollow';
      if (decoded.kind === 'instanceSpotFollow' && record.requestSequence !== undefined) {
        return 'protocolError';
      }
      const instanceMetadata =
        instanceMessage && (record.flags & M6bServiceWireFlag.metadata) !== 0;
      const statefulMetadata =
        (decoded.kind === 'spotSend' ||
          decoded.kind === 'spotRequest' ||
          decoded.kind === 'actorSend' ||
          decoded.kind === 'actorRequest') &&
        (record.flags & M6bServiceWireFlag.metadata) !== 0;
      const singleFrameInfrastructure =
        decoded.kind === 'userSpotCreate' ||
        decoded.kind === 'userSpotClose' ||
        decoded.kind === 'actorCreate' ||
        decoded.kind === 'actorDestroy' ||
        decoded.kind === 'messageFollow' ||
        decoded.kind === 'boundSessionReplaced' ||
        decoded.kind === 'boundSessionClose';
      if (
        record.parts.length < 1 ||
        record.parts.length > (instanceMetadata || statefulMetadata ? 3 : 2) ||
        (hasPayload &&
          decoded.kind !== 'actorJoin' &&
          record.parts.length !== ((record.flags & M6bServiceWireFlag.metadata) !== 0 ? 3 : 2)) ||
        (instanceMessage && record.parts.length !== (instanceMetadata ? 3 : 2)) ||
        (singleFrameInfrastructure && record.parts.length !== 1)
      ) {
        return 'protocolError';
      }
      const metadataFrame =
        instanceMetadata || statefulMetadata
          ? validateServiceMetadataFrame(record.parts[1]!)
          : undefined;
      const canonicalPayload =
        canonicalActorJoin?.payload === undefined
          ? undefined
          : {
              packetName: canonicalActorJoin.payload.packetName,
              contentType: canonicalActorJoin.payload.contentType,
              payload: Buffer.from(canonicalActorJoin.payload.payload)
            };
      const payloadFrame =
        canonicalPayload === undefined
          ? record.parts.length >= 2
            ? record.parts[record.parts.length - 1]
            : undefined
          : encodeOwnedApplicationPayload(canonicalPayload);
      try {
        return await this.handleIngress(
          record,
          decoded,
          payloadFrame,
          metadataFrame,
          canonicalActorJoin,
          canonicalPayload
        );
      } catch (error) {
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
          this.replyWire(record, correlation, result.terminalResult, result.failureCode);
          return 'infrastructure';
        }
        if (error instanceof ServiceStaleGenerationError) return 'protocolError';
        if (error instanceof ZLinkFrameworkException) {
          const kind = internalFrameworkErrorKind(error);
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
    metadataFrame?: Buffer,
    canonicalActorJoin?: ActorJoin28,
    canonicalActorJoinPayload?: ServiceApplicationPayload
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
        if (record.source.targetNodeRid !== ingress.sourceRoutingId) {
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
        const targetGeneration =
          record.target.targetNodeRid === this.nodeRid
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
        const actor =
          record.boundSession === undefined
            ? this.validateActorMessageFence(record.target, ingress, record, payloadFrame)
            : this.validateActorFence(record.target);
        if (actor === undefined) return 'infrastructure';
        if (record.boundSession !== undefined) {
          const binding = this.registry.validateBoundSession(
            record.target.actor,
            record.boundSession.bindingGeneration
          );
          if (
            !routingIdsEqual(binding.sessionRid, record.boundSession.sessionRid) ||
            binding.sessionOwnerNodeRid !== ingress.sourceRoutingId
          ) {
            throw new ServiceStaleGenerationError('binding', record.target.actor.actorId);
          }
          if (
            !this.registry.acceptBoundSessionSequence(
              record.target.actor,
              record.boundSession.bindingGeneration,
              record.boundSession.sequence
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
              this.replyWire(
                ingress,
                record.correlation!,
                result.terminalResult,
                result.failureCode
              );
              return 'infrastructure';
            }
            const tracePoint = flowIfEnabled(reporter?.flow, ZLinkMessageFlowOutcome.Dropped);
            if (tracePoint !== undefined) {
              tracePoint.trace({
                outcome: ZLinkMessageFlowOutcome.Dropped,
                surface: ZLinkDispatchErrorSurface.StreamSession,
                messageKind: ZLinkDispatchMessageKind.Send,
                packetName: decodeApplicationPayloadView(payloadFrame!).packetName,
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
            messageFollowOrigin: {
              get requestSource() {
                return ingress.requestSource;
              },
              target: record.target,
              sourceNodeRid: ingress.sourceRoutingId,
              originalOperation: record.operation,
              originalReplyRouteId: record.correlation ?? 0n
            },
            ...(record.kind === 'actorRequest'
              ? { reply: this.replyPort(ingress, record.correlation) }
              : {})
          }
        );
      }
      case 'logicalMulticast':
        await this.enqueueLogicalMulticastFrame(
          record.channelName,
          record.topic,
          record.sourceSpotId,
          payloadFrame!,
          ingress.sourceRoutingId,
          requireApplicationJobOwner(ingress)
        );
        return 'application';
      case 'actorLookup':
        return this.replyLookup(ingress, record);
      case 'actorDestroy':
        if (
          record.actor.actor.nodeRid === this.nodeRid &&
          record.actor.targetNodeGeneration === this.nodeGeneration
        ) {
          this.userSpotOperationHandler?.destroyActor?.(record.actor);
        }
        return 'infrastructure';
      case 'actorJoin':
        // Canonical command-28 is a request/reply control.  A one-way ingress
        // cannot carry its typed terminal, so report it as a protocol error
        // through RawServiceMeshRuntime rather than attempting replyWire().
        if (canonicalActorJoin !== undefined && ingress.requestSequence === undefined) {
          return 'protocolError';
        }
        this.validateSpotFence(record.target);
        return this.enqueueActorJoin(
          ingress,
          record,
          payloadFrame,
          canonicalActorJoin,
          canonicalActorJoinPayload
        );
      case 'boundSessionBind':
        return await this.replySessionBind(ingress, record);
      case 'boundSessionClose':
        return await this.handleBoundSessionClose(ingress, record);
      case 'boundSessionReplaced':
        return this.handleBoundSessionReplaced(ingress, record);
      case 'boundSessionSend':
        return await this.deliverBoundSession(ingress, record);
      case 'instanceSpot': {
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
                payloadFrame!,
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
          payloadFrame!,
          metadataFrame
        );
      }
      case 'userSpotCreate':
      case 'userSpotClose':
      case 'actorCreate':
        return this.handleUserSpotOperation(ingress, record);
    }
  }

  private enqueueReadyInstanceSend(
    ingress: RawServiceIngressRecord,
    record:
      | ServiceReadyInstanceRecord
      | Extract<ServiceStatefulWireRecord, { kind: 'instanceSpotFollow' }>,
    payloadFrame: Buffer,
    metadataFrame?: Buffer
  ): RawServicePumpResult | undefined {
    const target = record.kind === 'instanceSpot' ? record.route : record.target;
    let route = this.readyInstanceSendRoute(target);
    const admission =
      route === undefined
        ? this.relocationRequestAdmission?.({
            kind: 'instanceSpot',
            target: 'targetSpotId' in target ? instanceRouteAsDirectRoute(target) : target
          })
        : undefined;
    route ??= this.readyInstanceSendRoute(target);
    const staged =
      route === undefined &&
      admission?.kind === 'instanceSpot' &&
      (record.kind === 'instanceSpotFollow' || record.route.ownerId === admission.route.ownerId)
        ? admission
        : undefined;
    const localRoute = route ?? staged?.route;
    if (localRoute === undefined) return undefined;

    const message: ServiceReadyInstanceRecord =
      record.kind === 'instanceSpot'
        ? record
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
    this.validateInstanceIngress(ingress, message);
    // The confirmation callback runs in a microtask after synchronous enqueue assigns queued.
    let queued: RawServicePumpResult | undefined;
    const confirmed = Promise.resolve().then(async () => {
      if (queued !== 'application' || !(await staged.confirm())) return false;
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
      undefined,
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
    payloadFrame: Buffer,
    metadataFrame?: Buffer
  ): Promise<RawServicePumpResult> {
    const hop = nextSpotMessageFollowHop(previousHop);
    if (hop === undefined) {
      return this.reportInstanceSpotDrop(
        source,
        target.spot.spotId,
        instanceSpotFollowUnavailable(target.spot.spotId)
      );
    }
    const parts = encodeInstanceSpotFollow(source, target, hop, payloadFrame, metadataFrame);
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
    metadataFrame?: Buffer,
    localReply?: NonNullable<ServiceStatefulMailboxData['reply']>
  ): RawServicePumpResult {
    if (record.activation === 'ready') {
      const followed = this.holdOrRelaySpotMessage(ingress, record, localReply);
      if (followed !== undefined) return followed;
    }
    if (record.activation === 'missing' && this.asyncInstanceAuthority !== undefined) {
      const ownedIngress = shareIngressOwnership(ingress);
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
      const ownedIngress = shareIngressOwnership(ingress);
      void this.continueReadyInstanceMaterialization(
        ownedIngress,
        record,
        payloadFrame,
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
    metadataFrame?: Buffer,
    onHandlerTurnStarted?: () => void,
    applicationTargetOverride?: ServiceInstanceApplicationTarget,
    spotTargetAdmission?: ServiceSpotTargetAdmission
  ): RawServicePumpResult {
    let operationKey: string | undefined;
    if (record.activation === 'missing') {
      const now = BigInt(Date.now());
      for (const [key, deadline] of this.admittedInstanceOperations) {
        if (deadline < now) this.admittedInstanceOperations.delete(key);
      }
      operationKey = instanceOperationKey(record);
      if (this.admittedInstanceOperations.has(operationKey)) return 'application';
    }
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
      ...(record.activation === 'missing' ? { deadlineUnixMs: record.deadlineUnixMs } : {}),
      ...(metadataFrame === undefined ? {} : { applicationMetadata: metadataFrame }),
      ...(terminalCompletion === undefined ? {} : { onTerminalCompletion: terminalCompletion }),
      ...(onHandlerTurnStarted === undefined ? {} : { onHandlerTurnStarted }),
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
    if (operationKey !== undefined && result === 'application' && record.activation === 'missing') {
      this.admittedInstanceOperations.set(operationKey, record.deadlineUnixMs);
    }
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
    metadataFrame?: Buffer
  ): Promise<void> {
    try {
      this.validateInstanceIngress(ingress, record);
      await this.activateMissingInstanceAsync(record, payloadFrame, metadataFrame, (activation) => {
        if (this.closed) return;
        const terminal = this.activationTerminalCompletion(record.target, activation.route);
        const admitted = this.enqueueActivatedInstanceSpot(
          ingress,
          record,
          payloadFrame,
          activation.spot,
          localReply,
          terminal.onTerminalCompletion,
          metadataFrame,
          terminal.onHandlerTurnStarted,
          this.instanceApplicationTarget(record, activation.route.objectGeneration)
        );
        if (admitted !== 'application') {
          throw new Error('Activated Instance message was not admitted to the local queue.');
        }
      });
    } catch (error) {
      this.finishMissingInstanceActivationFailure(ingress, record, error, localReply, payloadFrame);
    }
  }

  private async continueReadyInstanceMaterialization(
    ingress: RawServiceIngressRecord,
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'ready' }
    >,
    payloadFrame: Buffer,
    metadataFrame?: Buffer
  ): Promise<void> {
    try {
      if (!this.acceptsLocalMissingInstancePlacement()) {
        // A stale Ready route must not rematerialize an Instance Spot on a
        // node that has already withdrawn placement admission for relocation.
        throw new ServiceStaleGenerationError('spot', record.route.targetSpotId);
      }
      const { intent, route } = this.requireReadyInstanceApplicationRoute(ingress, record);
      const applicationTarget = {
        targetSpotId: record.route.targetSpotId,
        stableType: intent.instanceType,
        objectGeneration: route.objectGeneration
      };
      await this.instanceApplicationLifecycle?.materialize(
        applicationTarget,
        route.objectGeneration
      );
      if (this.closed) return;
      const followed = ingress.command === M6bServiceWireCommand.instanceSpotFollow;
      const latestRoute = followed
        ? this.readyInstanceSendRoute(instanceRouteAsDirectRoute(record.route))
        : this.instanceIntents.get(record.route.targetSpotId)?.route;
      if (followed && latestRoute === undefined) {
        throw instanceSpotFollowUnavailable(record.route.targetSpotId);
      }
      const refreshedRecord =
        latestRoute !== undefined && sameInstanceApplicationOwner(latestRoute, record.route)
          ? { ...record, route: latestRoute }
          : record;
      this.publishCommittedInstanceRoute(intent.instanceType, refreshedRecord.route);
      const spot = this.requireInstanceActivation(ingress, refreshedRecord);
      const admitted = this.enqueueActivatedInstanceSpot(
        ingress,
        record,
        payloadFrame,
        spot,
        undefined,
        this.instanceApplicationTerminalCompletion(this.instanceApplicationTarget(refreshedRecord)),
        metadataFrame,
        undefined,
        this.instanceApplicationTarget(refreshedRecord)
      );
      if (admitted !== 'application') {
        throw new Error('Rematerialized Instance message was not admitted to the local queue.');
      }
    } catch (error) {
      if (ingress.command === M6bServiceWireCommand.instanceSpotFollow) {
        this.reportInstanceSpotDrop(record, record.route.targetSpotId, error);
        return;
      }
      if (
        record.operationKind !== 'request' ||
        record.replyRouteId === undefined ||
        ingress.requestSequence === undefined
      )
        return;
      const result = failure(error);
      this.replyWire(ingress, record.replyRouteId, result.terminalResult, result.failureCode);
    }
  }

  /**
   * Spot messaging §4 step 12 with §7 step 1: a Close waits for the first terminal
   * record only of a message whose handler turn started before it; a message queued
   * behind that Close is not counted, so it cannot hold the Close it follows.
   */
  activationTerminalCompletion(
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence
  ): {
    readonly onTerminalCompletion: () => Promise<void>;
    readonly onHandlerTurnStarted: () => void;
  } {
    let completion: Promise<void> | undefined;
    let started = false;
    const applicationTarget: ServiceInstanceApplicationTarget = {
      targetSpotId: target.targetSpotId,
      stableType: target.stableType,
      objectGeneration: route.objectGeneration
    };
    const onHandlerTurnStarted = (): void => {
      if (started || completion !== undefined) return;
      started = true;
      this.beginInstanceAuthorityOperation(target.targetSpotId);
    };
    const onTerminalCompletion = (): Promise<void> =>
      (completion ??= (async () => {
        let authorityCompletionSignaled = !started;
        try {
          const released = await this.asyncInstanceAuthority?.complete(target, route);
          if (!authorityCompletionSignaled) {
            this.completeInstanceAuthorityOperation(target.targetSpotId);
            authorityCompletionSignaled = true;
          }
          if (released !== undefined) {
            const authorityReleased =
              (await this.instanceApplicationLifecycle?.completeTerminal(applicationTarget)) ??
              false;
            if (!authorityReleased) {
              this.replaceCommittedInstanceRoute(target.stableType, route, released);
            } else {
              this.forgetClosedInstanceRoute(released);
            }
          }
        } finally {
          if (!authorityCompletionSignaled) {
            this.completeInstanceAuthorityOperation(target.targetSpotId);
          }
        }
      })());
    return { onTerminalCompletion, onHandlerTurnStarted };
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

  private beginInstanceAuthorityOperation(spotId: string): void {
    const key = String(spotId);
    this.pendingInstanceAuthorityTerminals.set(
      key,
      (this.pendingInstanceAuthorityTerminals.get(key) ?? 0) + 1
    );
  }

  private completeInstanceAuthorityOperation(spotId: string): void {
    const key = String(spotId);
    const pending = this.pendingInstanceAuthorityTerminals.get(key);
    if (pending === undefined || pending <= 1) {
      this.pendingInstanceAuthorityTerminals.delete(key);
      this.completeInstanceApplicationWaitersIfQuiescent(key);
      return;
    }
    this.pendingInstanceAuthorityTerminals.set(key, pending - 1);
  }

  private completeInstanceApplicationWaitersIfQuiescent(key: string): void {
    if ((this.pendingInstanceAuthorityTerminals.get(key) ?? 0) !== 0) return;
    const waiters = this.instanceApplicationWaiters.get(key);
    if (waiters === undefined) return;
    this.instanceApplicationWaiters.delete(key);
    for (const waiter of waiters) waiter();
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
      const result = failure(error);
      if (localReply !== undefined) {
        localReply(result.terminalResult, result.failureCode);
      } else if (ingress.requestSequence !== undefined && record.replyRouteId !== undefined) {
        this.replyWire(ingress, record.replyRouteId, result.terminalResult, result.failureCode);
      }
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
      payloadFrame === undefined ? undefined : decodeApplicationPayloadView(payloadFrame);
    const header =
      payload?.contentType === SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
        ? decodeChannelHeader(
            decodeMultipartApplicationParts(payloadFrame!, ZLinkBufferMessage.fromOwned),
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
      // The authority commit is externally visible before the asynchronous
      // activation continuation can publish its in-memory intent. If the
      // local ready projection already carries the exact object and owner
      // fence from the received route, publish that validated projection
      // instead of rejecting a following request while publication finishes.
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
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>
  ): void {
    // The raw MeshNode already validated the forwarding peer's current connection.
    if (ingress.command === M6bServiceWireCommand.instanceSpotFollow) return;
    const expectedSourceGeneration = this.ingressSourceGeneration(ingress);
    if (
      record.sourceNodeRid !== ingress.sourceRoutingId ||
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
      target.targetNodeRid !== this.nodeRid ||
      target.targetNodeGeneration !== this.nodeGeneration ||
      record.deadlineUnixMs < BigInt(Date.now())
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

  activateMissingInstanceAsync(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    payloadFrame: Buffer,
    metadataFrame: Buffer | undefined,
    admit: (activation: {
      readonly spot: Pick<ServiceSpotState, 'ref'>;
      readonly route: ServiceInstanceRouteFence;
    }) => void
  ): Promise<unknown> {
    const key = record.target.targetSpotId;
    const pending = this.pendingInstanceActivations.get(key);
    const metric =
      pending === undefined
        ? this.dispatchErrors?.metrics?.startInstanceSpotActivation(
            record.target.targetMeshName,
            record.target.stableType
          )
        : undefined;
    const ready =
      pending ??
      this.runMissingInstanceActivation(record, payloadFrame, metadataFrame).then(
        (activation) => {
          metric?.complete('ready');
          return { ...activation, stableType: record.target.stableType };
        },
        (error) => {
          metric?.complete(instanceActivationOutcome(error));
          throw error;
        }
      );
    const operation = ready.then(async (value) => {
      if (pending !== undefined) {
        await this.asyncInstanceAuthority?.read(
          record.target,
          undefined,
          {
            ...record,
            targetMeshName: record.target.targetMeshName,
            ...(metadataFrame === undefined ? {} : { metadataFrame }),
            applicationPayloadFrame: payloadFrame
          },
          (route) => this.localReadyInstance(record.target, route) !== undefined
        );
      }
      if (value.stableType !== record.target.stableType) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.TypeMismatch,
          'Instance Spot type does not match.'
        );
      }
      admit(value);
      return value;
    });
    // The caller owns operation failure. Keep the activation available for later participants.
    const activation = operation.then(
      (value) => value,
      () => ready
    );
    this.pendingInstanceActivations.set(key, activation);
    const clear = () => {
      if (this.pendingInstanceActivations.get(key) === activation) {
        this.pendingInstanceActivations.delete(key);
      }
    };
    void activation.then(clear, clear);
    return operation;
  }

  async runMissingInstanceActivation(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    payloadFrame: Buffer,
    metadataFrame?: Buffer
  ): Promise<{
    readonly spot: Pick<ServiceSpotState, 'ref'>;
    readonly route: ServiceInstanceRouteFence;
  }> {
    const deadline = operationDeadline(record.deadlineUnixMs);
    try {
      deadline.signal.throwIfAborted();
      return await awaitWithAbort(
        this.runMissingInstanceActivationCore(record, payloadFrame, metadataFrame, deadline.signal),
        deadline.signal
      );
    } catch (error) {
      if (isAbortError(error) && deadline.signal.aborted) throw deadline.signal.reason;
      throw error;
    } finally {
      deadline.close();
    }
  }

  private async runMissingInstanceActivationCore(
    record: Extract<
      ServiceStatefulWireRecord,
      { readonly kind: 'instanceSpot'; readonly activation: 'missing' }
    >,
    payloadFrame: Buffer,
    metadataFrame: Buffer | undefined,
    signal: AbortSignal
  ): Promise<{
    readonly spot: Pick<ServiceSpotState, 'ref'>;
    readonly route: ServiceInstanceRouteFence;
  }> {
    const target = record.target;
    if (
      target.targetNodeRid !== this.nodeRid ||
      target.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    const authority = this.asyncInstanceAuthority;
    if (authority === undefined) {
      throw new Error('Async Instance activation authority is not registered.');
    }

    const activationRequest = {
      ...record,
      targetMeshName: record.target.targetMeshName,
      ...(metadataFrame === undefined ? {} : { metadataFrame }),
      applicationPayloadFrame: payloadFrame
    };
    const current = await authority.read(
      target,
      true,
      activationRequest,
      (route) => this.localReadyInstance(target, route) !== undefined
    );
    const local = this.registry.spot(target.targetSpotId);
    if (
      current.kind === 'creating' &&
      current.authority?.allocation.state === 'active' &&
      this.instanceApplicationLifecycle?.isMaterializing?.(target) === true
    ) {
      return {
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
      };
    }
    if (current.kind === 'ready' && current.route.targetNodeRid !== this.nodeRid) {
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
      return {
        spot: { ref: { spotId: target.targetSpotId, generation: current.route.objectGeneration } },
        route: current.route
      };
    }
    if (!this.acceptsLocalMissingInstancePlacement()) {
      // A draining or retiring node must not create a successor generation
      // from a stale client route while relocation is publishing its target.
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    if (current.kind === 'ready') {
      if (current.route.targetNodeGeneration !== this.nodeGeneration) {
        throw new ServiceStaleGenerationError('spot', target.targetSpotId);
      }
      const readyLocal = this.localReadyInstance(target, current.route);
      if (readyLocal !== undefined) {
        return { spot: readyLocal, route: current.route };
      }
      return await this.reconcileReadyInstanceProjection(target, current.route, authority);
    }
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
    const reserved = await authority.reserve(activationRequest, signal);
    if (this.closed || signal.aborted) {
      const error = new ZLinkFrameworkException(
        this.closed
          ? ZLinkFrameworkErrorKind.ShuttingDown
          : ZLinkFrameworkErrorKind.DeadlineExceeded,
        this.closed ? 'Runtime stopped during Instance activation.' : 'Operation deadline exceeded.'
      );
      await authority.abort(target, reserved.reservation);
      throw error;
    }

    let activation: { readonly spot: ServiceSpotState; readonly created: boolean };
    try {
      await this.instanceApplicationLifecycle?.materialize(target, reserved.reservation.attempt);
      signal.throwIfAborted();
      activation = this.activateInstanceSpot(
        target.targetSpotId,
        target.stableType,
        reserved.reservation.attempt,
        reserved.reservation.authorityOwnerGeneration
      );
    } catch (error) {
      await authority.abort(target, reserved.reservation);
      await this.instanceApplicationLifecycle?.discard(target);
      throw error;
    }
    let committed: Awaited<ReturnType<ServiceAsyncInstanceActivationAuthority['commit']>>;
    try {
      committed = await authority.commit(
        target,
        reserved.reservation,
        activation.spot,
        record.deadlineUnixMs
      );
    } catch (error) {
      if (activation.created) this.registry.closeSpot(activation.spot.ref);
      await this.instanceApplicationLifecycle?.discard(target);
      throw error;
    }
    if (committed.kind === 'lost') {
      if (activation.created) this.registry.closeSpot(activation.spot.ref);
      await this.instanceApplicationLifecycle?.discard(target);
      throw activationRefused();
    }
    if (!routeMatchesLocal(committed.route, activation.spot, this.nodeRid, this.nodeGeneration)) {
      if (activation.created) this.registry.closeSpot(activation.spot.ref);
      await this.instanceApplicationLifecycle?.discard(target);
      throw new ServiceStaleGenerationError('spot', target.targetSpotId);
    }
    this.publishCommittedInstanceRoute(target.stableType, committed.route);
    return { spot: activation.spot, route: committed.route };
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
    authority: ServiceAsyncInstanceActivationAuthority
  ): Promise<{ readonly spot: ServiceSpotState; readonly route: ServiceInstanceRouteFence }> {
    await this.instanceApplicationLifecycle?.materialize(target, route.objectGeneration);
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
    const confirmed = await authority.read(target);
    if (confirmed.kind !== 'ready' || !sameInstanceRoute(confirmed.route, route)) {
      if (confirmed.kind === 'ready' && confirmed.route.targetNodeRid !== this.nodeRid) {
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
    return { spot: current, route: confirmed.route };
  }

  private publishCommittedInstanceRoute(
    stableType: string,
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): void {
    const directRoute = instanceRouteAsDirectRoute(route);
    const expectedDirectRoute =
      expectedCurrentRoute === undefined
        ? undefined
        : expectedCurrentRoute === null
          ? null
          : instanceRouteAsDirectRoute(expectedCurrentRoute);
    this.rememberSpotRoute(directRoute, expectedDirectRoute);
    this.registerInstanceIntent(stableType, route, expectedCurrentRoute);
    const target = this.instanceSpotApplicationTarget(route.targetSpotId);
    if (target !== undefined)
      this.instanceApplicationLifecycle?.publish?.({ targetSpotId: route.targetSpotId, ...target });
  }

  private replaceCommittedInstanceRoute(
    stableType: string,
    previous: ServiceInstanceRouteFence,
    next: ServiceInstanceRouteFence
  ): boolean {
    const current = this.instanceIntents.get(previous.targetSpotId);
    if (current === undefined || !sameInstanceRoute(current.route, previous)) {
      return false;
    }
    // A terminal completion can advance only the durable StoreVersion while
    // the same authority owner continues to serve the same Instance. Remove
    // the exact previous cache entry before publishing that validated result;
    // rememberSpotRoute must continue rejecting an unrelated same-generation
    // stale route.
    this.forgetSpotRoute(
      {
        spotId: previous.targetSpotId,
        generation: previous.objectGeneration
      },
      previous.authorityOwnerGeneration,
      previous.storeVersion
    );
    this.publishCommittedInstanceRoute(stableType, next, previous);
    return true;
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
    payloadFrame: Buffer | undefined,
    canonicalActorJoin?: ActorJoin28,
    canonicalApplicationPayload?: ServiceApplicationPayload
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
      ...(canonicalActorJoin === undefined
        ? {}
        : {
            canonicalActorJoin: {
              handoffId: canonicalActorJoinHandoffId({
                sourceActorNodeRid: canonicalActorJoin.actor.targetNodeRid,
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
          })
    };
    const applicationFrame = payloadFrame ?? encodeOwnedApplicationPayload(emptyPayload());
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

  private replyLookup(
    ingress: RawServiceIngressRecord,
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'actorLookup' }>
  ): RawServicePumpResult {
    const actor = this.registry.actor(record.actorId);
    if (actor === undefined) {
      this.replyWire(ingress, record.correlation, RequestResult.NotFound, ACTOR_ROUTE_NOT_FOUND);
    } else {
      this.replyWire(ingress, record.correlation, RequestResult.Ok, 0, undefined, {
        kind: 'actorLookup',
        actor: actor.ref,
        spot: actor.spot,
        membershipEpoch: actor.membershipEpoch,
        authorityOwnerGeneration: actor.authorityOwnerGeneration
      });
    }
    return 'infrastructure';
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
          (terminalResult, failureCode, completedBinding) => {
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
                : undefined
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
    ingress: RawServiceIngressRecord,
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
    try {
      const delivery = this.sessionDeliveries.get(actorKey(record.actor));
      const sessionOwner = this.localSessionOwner();
      if (
        sessionOwner === undefined ||
        !sessionOwnerFenceMatches(sessionOwner, record.session) ||
        delivery === undefined ||
        delivery.binding.actor.generation !== record.actor.generation ||
        !exactRetiredDelivery(delivery.binding, record.session) ||
        delivery.close === undefined
      ) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          'The requested session binding is no longer current.'
        );
      }
      await this.enqueueSessionDelivery(delivery, () => {
        if (
          ingress.sourceRoutingId === this.nodeRid &&
          !this.operations.isPending(record.correlation)
        ) {
          throw new OperationCancelledError(
            record.correlation,
            'Session close is already terminal.'
          );
        }
        return delivery.close!();
      });
      this.replyWire(ingress, record.correlation, RequestResult.Ok, 0);
    } catch (error) {
      const result = failure(error);
      this.replyWire(ingress, record.correlation, result.terminalResult, result.failureCode);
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
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionReplaced' }>
  ): RawServicePumpResult {
    const authority = record.actorAuthority;
    if (authority.actor.nodeRid !== ingress.sourceRoutingId) {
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
    const key = replacementNoticeKey(record);
    if (this.appliedReplacementNotices.has(key)) return 'infrastructure';
    const deliveryKey = actorKey(actor);
    const current = this.sessionDeliveries.get(deliveryKey);
    const retired = this.retiredSessionDeliveries.get(
      sessionDeliveryKey({
        actor,
        sessionRid: record.retiredSession.sessionRid,
        sessionOwnerNodeRid: this.nodeRid,
        sessionOwnerNodeGeneration: record.retiredSession.sessionOwnerNodeGeneration,
        sessionOwnerId: record.retiredSession.sessionOwnerId,
        sessionOwnerLeaseGeneration: record.retiredSession.sessionOwnerLeaseGeneration,
        bindingGeneration: record.retiredSession.retiredBindingGeneration
      })
    );
    const delivery =
      current !== undefined && exactRetiredDelivery(current.binding, record.retiredSession)
        ? current
        : retired !== undefined && exactRetiredDelivery(retired.binding, record.retiredSession)
          ? retired
          : undefined;
    if (delivery === undefined) return 'infrastructure';
    this.appliedReplacementNotices.add(key);
    this.retireSessionDelivery(delivery);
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
    const notice =
      previous.sessionOwnerNodeRid === this.nodeRid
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
      current.sessionOwnerNodeRid !== ingress.sourceRoutingId ||
      current.sessionOwnerNodeGeneration !== sourceGeneration
    ) {
      this.replyWire(ingress, record.correlation, RequestResult.Ok, 0);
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
            this.retireSessionDelivery(currentDelivery);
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
      parts: [
        Buffer.from([
          SERVICE_WIRE_MAGIC[0],
          SERVICE_WIRE_MAGIC[1],
          SERVICE_WIRE_MAJOR,
          M6bServiceWireCommand.boundSessionBind,
          0
        ])
      ],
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
    record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionSend' }>
  ): Promise<RawServicePumpResult> {
    const result = await this.submitCurrentBoundSession(
      record.actor.actor,
      record.expectedBindingGeneration,
      record.payload,
      record.channel,
      ingress.sourceRoutingId,
      ingress.applicationJobOwner
    );
    return result === SubmitResult.Ok ? 'application' : 'dropped';
  }

  private submitCurrentBoundSession(
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    payload: Uint8Array,
    channel: number | undefined,
    sourceRid: string | undefined,
    ingressOwner?: ApplicationIngressRecordOwner
  ): Promise<number> {
    // The binding key is ActorId and ObjectGeneration. Only the Session owner
    // compares the expected binding generation before admitting to its FIFO.
    const delivery = this.sessionDeliveries.get(actorKey(actor));
    if (
      delivery === undefined ||
      delivery.binding.bindingGeneration !== expectedBindingGeneration
    ) {
      this.traceRejectedBoundSessionSend(
        actor.actorId,
        sourceRid,
        undefined,
        ZLinkDispatchErrorReason.StaleTarget
      );
      return Promise.resolve(
        sourceRid === undefined ? SubmitResult.NotConnected : SubmitResult.NotFound
      );
    }

    return this.deliverCurrentBoundSession(delivery, payload, channel, sourceRid, ingressOwner);
  }

  private async deliverCurrentBoundSession(
    delivery: ServiceSessionDelivery,
    payload: Uint8Array,
    channel: number | undefined,
    sourceRid: string | undefined,
    ingressOwner?: ApplicationIngressRecordOwner
  ): Promise<number> {
    const { actor, sessionRid } = delivery.binding;
    const job = ingressOwner?.takeInitial('application');
    let result: number;
    try {
      const submitted = await this.enqueueSessionDelivery(delivery, () => {
        job?.releaseBeforeHandler();
        return delivery.deliver(sessionRid, payload, channel);
      });
      if (submitted) return SubmitResult.Ok;
      this.traceRejectedBoundSessionSend(
        actor.actorId,
        sourceRid,
        sessionRid,
        ZLinkDispatchErrorReason.StaleTarget
      );
      result = SubmitResult.NotFound;
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        result = error.result;
      } else if (
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.ShuttingDown
      ) {
        result = SubmitResult.Terminated;
      } else if (
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.Unavailable
      ) {
        result = SubmitResult.NotConnected;
      } else {
        throw error;
      }
      this.traceRejectedBoundSessionSend(
        actor.actorId,
        sourceRid,
        sessionRid,
        submitResultReason(result),
        error
      );
    } finally {
      job?.close();
    }
    return sourceRid === undefined && channel !== undefined && result === SubmitResult.NotFound
      ? SubmitResult.NotConnected
      : result;
  }

  private traceRejectedBoundSessionSend(
    actorId: string,
    sourceRid: string | undefined,
    sessionRid: string | undefined,
    errorReason: ZLinkDispatchErrorReason,
    error?: unknown
  ): void {
    // Local calls surface rejection through their submit result and caller.
    if (sourceRid === undefined) return;
    const tracePoint = flowIfEnabled(this.dispatchErrors?.flow, ZLinkMessageFlowOutcome.Dropped);
    if (tracePoint === undefined) return;
    tracePoint.trace({
      outcome: ZLinkMessageFlowOutcome.Dropped,
      surface: ZLinkDispatchErrorSurface.StreamSession,
      messageKind: ZLinkDispatchMessageKind.Send,
      meshName: this.dispatchErrorMeshName,
      sourceRid,
      actorId,
      streamSessionId: sessionRid === undefined ? undefined : encodeRoutingIdStorageHex(sessionRid),
      errorReason,
      errorAction: ZLinkDispatchErrorAction.Drop,
      ...dispatchErrorDetails(error)
    });
  }

  private prepareRequestSource(
    ingress: RawServiceIngressRecord,
    stateful: ServiceStatefulMailboxData,
    signal: AbortSignal
  ): boolean | Promise<boolean> {
    const reject = (error: unknown): false => {
      if (signal.aborted) return false;
      if (!(error instanceof ZLinkFrameworkException)) throw error;
      const result = failure(error);
      stateful.reply?.(result.terminalResult, result.failureCode);
      return false;
    };
    if (signal.aborted) return false;
    try {
      const pending = this.acceptRequestSource(ingress, signal);
      return pending === undefined
        ? true
        : awaitWithAbort(pending, signal).then(() => true, reject);
    } catch (error) {
      return reject(error);
    }
  }

  prepareDispatch(record: ServiceMailboxRecord, signal: AbortSignal): boolean | Promise<boolean> {
    return this.prepareRequestSource(
      record.ingress!,
      record.stateful as ServiceStatefulMailboxData,
      signal
    );
  }

  enqueueApplicationFrame(
    ingress: RawServiceIngressRecord,
    owner: string,
    payloadFrame: Buffer,
    stateful: ServiceStatefulMailboxData
  ): RawServicePumpResult {
    return this.enqueueFrame('application', ingress, owner, payloadFrame, stateful);
  }

  private enqueueLifecycleFrame(
    ingress: RawServiceIngressRecord,
    owner: string,
    payloadFrame: Buffer,
    stateful: ServiceStatefulMailboxData
  ): RawServicePumpResult {
    return this.enqueueFrame('infrastructure', ingress, owner, payloadFrame, stateful);
  }

  private enqueueFrame(
    domain: 'application' | 'infrastructure',
    ingress: RawServiceIngressRecord,
    owner: string,
    payloadFrame: Buffer,
    stateful: ServiceStatefulMailboxData
  ): RawServicePumpResult {
    const applicationJob = requireApplicationJobOwner(ingress).takeInitial(domain);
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
      stateful,
      sourcePreparationOwner:
        domain === 'application' &&
        stateful.spotTargetAdmission === undefined &&
        this.requestSourceAcceptance !== undefined &&
        (stateful.receiveKind === ReceiveKind.SpotSend ||
          stateful.receiveKind === ReceiveKind.SpotRequest ||
          stateful.receiveKind === ReceiveKind.ActorSend ||
          stateful.receiveKind === ReceiveKind.ActorRequest)
          ? this
          : undefined,
      applicationJob
    });
    if (accepted) {
      if (stateful.spotTargetAdmission === undefined) ingress.onAdmitted?.();
      return domain;
    }
    applicationJob.close();
    if (stateful.reply !== undefined) {
      const result = failure(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          `Mailbox owner '${owner}' no longer accepts work on this runtime.`
        )
      );
      stateful.reply(result.terminalResult, result.failureCode);
      return 'infrastructure';
    }
    return 'protocolError';
  }

  private async enqueueLogicalMulticast(
    channelName: string,
    topic: string,
    sourceSpotId: string,
    payload: ServiceApplicationPayload,
    sourceNodeRid = this.nodeRid
  ): Promise<void> {
    const applicationJobOwner = await this.raw.reserveLocalIngress();
    try {
      await this.enqueueLogicalMulticastFrame(
        channelName,
        topic,
        sourceSpotId,
        encodeOwnedApplicationPayload(payload),
        sourceNodeRid,
        applicationJobOwner
      );
    } finally {
      applicationJobOwner.close();
    }
  }

  private async enqueueLogicalMulticastFrame(
    channelName: string,
    topic: string,
    sourceSpotId: string,
    payloadFrame: Buffer,
    sourceNodeRid: string,
    applicationJobOwner: NonNullable<RawServiceIngressRecord['applicationJobOwner']>
  ): Promise<void> {
    const targets = [...this.subscriptions.entries()]
      .filter(([, values]) =>
        [...values].some((value) => {
          const separator = value.indexOf('\0');
          return (
            value.slice(0, separator) === channelName &&
            topicMatches(value.slice(separator + 1), topic)
          );
        })
      )
      .map(([spotId]) => spotId)
      .sort();
    for (const spotId of targets) {
      const spot = this.registry.spot(spotId);
      if (spot === undefined) continue;
      const applicationJob = await applicationJobOwner.acquire('application');
      const accepted = this.raw.mailbox.tryEnqueue({
        owner: `spot:${spotId}`,
        domain: 'application',
        parts: [encodeLogicalMulticastHeader(channelName, topic, sourceSpotId), payloadFrame],
        sourceRoutingId: sourceNodeRid,
        stateful: {
          receiveKind: ReceiveKind.SpotMulticast,
          operationKind: 0,
          sourceSpotId,
          channelName,
          topic,
          targetSpot: spot.ref
        } satisfies ServiceStatefulMailboxData,
        applicationJob
      });
      if (!accepted) {
        applicationJob.close();
        this.mailboxDropHandler?.({ kind: 'spot_multicast', owner: spotId });
      }
    }
  }

  private enqueueActorControl(
    spotId: string,
    control: ActorControlPayload,
    onTerminalCompletion?: () => void | Promise<void>
  ): void {
    const header = Buffer.from([
      SERVICE_WIRE_MAGIC[0],
      SERVICE_WIRE_MAGIC[1],
      SERVICE_WIRE_MAJOR,
      M6bServiceWireCommand.actorJoined,
      0
    ]);
    let terminalAttempted = false;
    void (async () => {
      const applicationJobOwner = await this.raw.reserveLocalIngress();
      let accepted = false;
      try {
        const applicationJob = applicationJobOwner.takeInitial('infrastructure');
        accepted = this.raw.mailbox.tryEnqueue({
          owner: `spot:${spotId}`,
          domain: 'infrastructure',
          parts: [header],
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
    ingress: RawServiceIngressRecord,
    binding: ServiceSessionBinding,
    actorAuthority: ServiceBoundSessionActorAuthority,
    reply: NonNullable<ServiceStatefulMailboxData['reply']>,
    acceptedBinding: () => ServiceSessionBinding
  ): boolean {
    const actor = binding.actor;
    requireSessionOwnerIdentity(binding);
    const header = Buffer.from([
      SERVICE_WIRE_MAGIC[0],
      SERVICE_WIRE_MAGIC[1],
      SERVICE_WIRE_MAJOR,
      M6bServiceWireCommand.boundSessionBind,
      0
    ]);
    const applicationJob = requireApplicationJobOwner(ingress).takeInitial('infrastructure');
    const accepted = this.raw.mailbox.tryEnqueue({
      owner: `actor:${actor.actorId}\0${actor.generation}`,
      domain: 'infrastructure',
      parts: [header],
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
      encodeStatefulReply(correlation, terminalResult, failureCode, tail),
      ...(payload === undefined ? [] : [encodeApplicationPayload(payload)])
    ];
    this.raw.replyService(ingress, parts);
  }

  private handleUserSpotOperation(
    ingress: RawServiceIngressRecord,
    record: ServiceUserSpotCreateRecord | ServiceUserSpotCloseRecord | ServiceActorCreateRecord
  ): RawServicePumpResult {
    if (
      ingress.requestSequence === undefined ||
      record.sourceNodeRid !== ingress.sourceRoutingId ||
      record.sourceNodeGeneration !== this.ingressSourceGeneration(ingress) ||
      (record.kind === 'actorCreate' && record.reservation.pendingCapacityDelta !== 1)
    ) {
      return 'protocolError';
    }
    const target =
      record.kind === 'userSpotCreate' || record.kind === 'actorCreate'
        ? record.reservation
        : record.target;
    if (
      target.targetNodeRid !== this.nodeRid ||
      target.targetNodeGeneration !== this.nodeGeneration
    ) {
      this.replyWire(ingress, record.correlation, RequestResult.Conflict, SPOT_MOVING);
      return 'infrastructure';
    }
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
        this.replyWire(ingress, record.correlation, RequestResult.TimedOut, 0);
        return 'infrastructure';
      }
      if (this.admittedUserSpotOperations.size >= USER_SPOT_OPERATION_CAPACITY) {
        this.releaseExpiredUserSpotOperations();
      }
      if (this.admittedUserSpotOperations.size >= USER_SPOT_OPERATION_CAPACITY) {
        this.replyWire(ingress, record.correlation, RequestResult.Busy, 0);
        return 'infrastructure';
      }
      const replayExpiresAtMs =
        performance.now() +
        Number(record.deadlineUnixMs - BigInt(Date.now())) +
        USER_SPOT_OPERATION_REPLAY_RETENTION_MS;
      const handler = this.userSpotOperationHandler;
      const result =
        handler === undefined
          ? Promise.resolve<ServiceUserSpotOperationResult>({
              terminalResult: RequestResult.InvalidState,
              failureCode: 0
            })
          : this.executeUserSpotOperation(handler, record);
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
          if (current?.result === result) current.settled = true;
        })
        .catch(() => undefined);
    }
    void admitted.result.then(
      (result) => {
        if (this.closed) return;
        this.raw.replyService(ingress, [
          encodeStatefulReply(
            record.correlation,
            result.terminalResult,
            result.failureCode,
            result.tail
          ),
          ...(result.payload === undefined ? [] : [encodeApplicationPayload(result.payload)])
        ]);
      },
      (error) => {
        if (this.closed) return;
        const failed = failure(error);
        this.replyWire(ingress, record.correlation, failed.terminalResult, failed.failureCode);
      }
    );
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
    record: ServiceUserSpotCreateRecord | ServiceUserSpotCloseRecord | ServiceActorCreateRecord
  ): Promise<ServiceUserSpotOperationResult> {
    const deadline = operationDeadline(record.deadlineUnixMs);
    try {
      const result =
        record.kind === 'userSpotCreate'
          ? await handler.create(record, deadline.signal)
          : record.kind === 'userSpotClose'
            ? await handler.close(record, deadline.signal)
            : handler.createActor === undefined
              ? {
                  terminalResult: RequestResult.InvalidState,
                  failureCode: 0
                }
              : await handler.createActor(record, deadline.signal);
      if (
        result.terminalResult === RequestResult.Ok &&
        (result.tail === undefined || result.tail.kind !== record.kind)
      ) {
        throw new ServiceWireProtocolError('User Spot success result omits its operation tail.');
      }
      return result;
    } catch (error) {
      const failed = failure(error);
      return failed;
    } finally {
      deadline.close();
    }
  }

  private async requestUserSpotOperation(
    targetNodeRid: string,
    header: Buffer,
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
    const completed = (parts: readonly Buffer[]) => {
      try {
        if (parts.length < 1 || parts.length > 2) {
          throw new ServiceWireProtocolError('Invalid creation operation reply parts.');
        }
        const decoded = decodeStatefulReply(
          parts[0]!,
          correlation,
          operationKind,
          parts.length >= 2
        );
        if (decoded.terminalResult !== RequestResult.Ok && parts.length !== 1) {
          throw new ServiceWireProtocolError('Failed creation operation reply carries a payload.');
        }
        if (operationKind === 'userSpotClose' && parts.length !== 1) {
          throw new ServiceWireProtocolError('User Spot close reply carries a payload.');
        }
        const value: ServiceUserSpotOperationResult = {
          terminalResult: decoded.terminalResult,
          failureCode: decoded.failureCode,
          ...(decoded.tail === undefined ? {} : { tail: decoded.tail as never }),
          ...(parts.length === 2 ? { payload: decodeApplicationPayload(parts[1]!) } : {})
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
      [header],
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
    if (targetNodeRid === this.nodeRid) {
      return this.requestLocalInfrastructure(
        (typeof parts === 'function' ? parts() : parts)[0]!,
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
    header: Buffer,
    requestSequence: bigint,
    pending: PendingOperation<unknown>
  ): Promise<readonly Buffer[]> {
    return new Promise((resolve, reject) => {
      const finish: NonNullable<ServiceMailboxRecord['reply']> = (parts) => {
        resolve(parts.map((part) => Buffer.from(part)));
      };
      void (async () => {
        const applicationJobOwner = await this.raw.reserveLocalIngress();
        try {
          if (!pending.isPending()) {
            await pending.promise;
            throw new OperationCancelledError(pending.id, 'Request is already terminal.');
          }
          const result = await this.ingress({
            command: header[SERVICE_WIRE_COMMAND_OFFSET]!,
            flags: header[SERVICE_WIRE_FLAGS_OFFSET]!,
            sourceRoutingId: this.nodeRid,
            requestSequence,
            reply: finish,
            parts: [header],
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
    wireParts: readonly Uint8Array[],
    targetNodeGeneration?: bigint
  ): Promise<number> {
    if (targetNodeRid === this.nodeRid) {
      this.requireOpen();
      const parts = copyRetainedServiceFrames(wireParts);
      const applicationJobOwner = await this.raw.reserveLocalIngress();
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
              command: parts[0]![SERVICE_WIRE_COMMAND_OFFSET]!,
              flags: parts[0]![SERVICE_WIRE_FLAGS_OFFSET]!,
              sourceRoutingId: this.nodeRid,
              sourceNodeGeneration: this.nodeGeneration,
              parts,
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
          command: parts[0]![SERVICE_WIRE_COMMAND_OFFSET]!,
          flags: parts[0]![SERVICE_WIRE_FLAGS_OFFSET]!,
          sourceRoutingId: this.nodeRid,
          sourceNodeGeneration: this.nodeGeneration,
          parts,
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
    return this.submitRemoteOneWay(targetNodeRid, wireParts, targetNodeGeneration);
  }

  private submitRemoteOneWay(
    targetNodeRid: string,
    wireParts: readonly Uint8Array[],
    targetNodeGeneration?: bigint
  ): Promise<number> {
    this.requireOpen();
    const admission = this.raw.sendApplication(targetNodeRid, wireParts, targetNodeGeneration);
    return Promise.resolve(admission).then((accepted) =>
      accepted ? SubmitResult.Ok : SubmitResult.NotConnected
    );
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
      | 'actorLookup'
      | 'actorJoin'
      | 'streamBind'
      | 'streamUnbind'
      | 'instanceSpotRequest',
    actor?: ServiceActorRef,
    onAdmitted?: () => void,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): void {
    if (targetNodeRid === this.nodeRid) {
      parts = copyRetainedServiceFrames(parts);
      const deadlineUnixMs = BigInt(Date.now() + Math.max(0, timeoutMs));
      void (async () => {
        const applicationJobOwner = await this.raw.reserveLocalIngress(pending.signal);
        try {
          if (!pending.isPending()) return;
          const localIngress: RawServiceIngressRecord = {
            command: parts[0]![SERVICE_WIRE_COMMAND_OFFSET]!,
            flags: parts[0]![SERVICE_WIRE_FLAGS_OFFSET]!,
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
        targetNodeGeneration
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
            targetNodeGeneration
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
      return encodeActorJoin28({
        correlation: pending.id,
        actor: {
          id: actor.actorId,
          generation: actor.generation,
          targetNodeRid: routingIdBytes(actor.nodeRid as never),
          targetNodeGeneration: actorRoute.targetNodeGeneration,
          expectedAuthorityOwnerGeneration: actorRoute.authorityOwnerGeneration,
          expectedOwnerLeaseGeneration: actorRoute.ownerLeaseGeneration
        },
        entry,
        targetSpot: {
          id: target.spot.spotId,
          generation: target.spot.generation,
          targetNodeRid: routingIdBytes(target.targetNodeRid as never),
          targetNodeGeneration: target.targetNodeGeneration,
          expectedAuthorityOwnerGeneration: target.authorityOwnerGeneration,
          expectedOwnerLeaseGeneration: target.ownerLeaseGeneration
        },
        ...(retainedPayload === undefined ? {} : { payload: retainedPayload })
      }).map((frame) => Buffer.from(frame));
    };
    let parts: readonly Buffer[] | (() => readonly Buffer[]);
    try {
      parts = initialTarget === undefined ? encode : encode();
    } catch (error) {
      this.canonicalActorJoinHandoffs.delete(pending.id);
      pending.replyFailure(error);
      return;
    }
    if (targetNodeRid === this.nodeRid) {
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
      | 'actorLookup'
      | 'actorJoin'
      | 'streamBind'
      | 'streamUnbind'
      | 'instanceSpotRequest',
    actor?: ServiceActorRef,
    deadlineUnixMs?: bigint,
    receiver?: import('./operation-registry').OperationObserver<unknown, unknown>
  ): Promise<void> {
    const canonicalActorJoin =
      operationKind === 'actorJoin' ? decodeActorJoin28(ingress.parts) : undefined;
    const decoded =
      canonicalActorJoin === undefined
        ? decodeStatefulHeader(ingress.parts[0]!)
        : statefulActorJoinFromCanonical(canonicalActorJoin);
    const payloadFrame =
      canonicalActorJoin?.payload === undefined
        ? ingress.parts.length < 2
          ? undefined
          : ingress.parts[1]
        : encodeOwnedApplicationPayload({
            packetName: canonicalActorJoin.payload.packetName,
            contentType: canonicalActorJoin.payload.contentType,
            payload: Buffer.from(canonicalActorJoin.payload.payload)
          });
    if (decoded.kind === 'actorLookup') {
      const found = this.registry.actor(decoded.actorId);
      pending.reply(
        found === undefined
          ? { terminalResult: RequestResult.NotFound, failureCode: ACTOR_ROUTE_NOT_FOUND }
          : {
              terminalResult: RequestResult.Ok,
              failureCode: 0,
              kindData: lookupKindData(found)
            }
      );
      return;
    }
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
        payloadFrame ?? encodeOwnedApplicationPayload(emptyPayload()),
        {
          receiveKind: ReceiveKind.SpotControl,
          operationKind: OperationKind.ActorJoin,
          correlation: decoded.correlation,
          targetSpot: decoded.target.spot,
          targetActor: decoded.actor.actor,
          kindData: control,
          ...(canonicalActorJoin?.payload === undefined
            ? {}
            : {
                canonicalApplicationPayload: {
                  packetName: canonicalActorJoin.payload.packetName,
                  contentType: canonicalActorJoin.payload.contentType,
                  payload: Buffer.from(canonicalActorJoin.payload.payload)
                }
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
        pending.reply({ terminalResult: RequestResult.Ok, failureCode: 0 });
      } catch (error) {
        pending.reply(failure(error));
      }
      return;
    }
    if (decoded.kind === 'instanceSpot') {
      const hasMetadata = (ingress.flags & M6bServiceWireFlag.metadata) !== 0;
      const metadataFrame = hasMetadata
        ? validateServiceMetadataFrame(ingress.parts[1]!)
        : undefined;
      this.enqueueInstanceSpot(
        ingress,
        decoded,
        ingress.parts[hasMetadata ? 2 : 1]!,
        metadataFrame,
        localReply
      );
      return;
    }
    pending.reply({
      terminalResult: RequestResult.ProtocolError,
      failureCode: 0
    });
    void operationKind;
  }

  private completeRemoteReply(
    pending: Pick<ServiceStatefulPendingOperation, 'id' | 'reply' | 'replyFailure'>,
    targetNodeRid: string,
    operationKind:
      | 'spotRequest'
      | 'actorRequest'
      | 'actorLookup'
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
      if (reply.length < 1 || reply.length > 2)
        throw new ServiceWireProtocolError('Invalid M6B reply parts.');
      const decoded = decodeStatefulReply(reply[0]!, pending.id, operationKind, reply.length >= 2);
      const payload = reply.length < 2 ? undefined : decodeApplicationPayload(reply[1]);
      const result = this.resultFromReply(
        decoded.terminalResult,
        decoded.failureCode,
        payload,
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
    if (tail?.kind === 'actorLookup') {
      const resolvedActor = { ...tail.actor, nodeRid: targetNodeRid };
      kindData = {
        kind: 'actorLookupCompletion',
        location: {
          actor: resolvedActor,
          spotId: tail.spot.spotId,
          spotGeneration: tail.spot.generation,
          membershipEpoch: tail.membershipEpoch
        }
      };
    } else if (tail?.kind === 'actorJoin' && actor !== undefined) {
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
      fence.actor.nodeRid !== this.nodeRid ||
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
      fence.actor.nodeRid !== this.nodeRid ||
      fence.targetNodeGeneration !== this.nodeGeneration
    ) {
      throw new ServiceStaleGenerationError('actor', fence.actor.actorId);
    }
    if (
      record?.kind === 'actorRequest' &&
      record.messageFollowHopCount === 0 &&
      ingress !== undefined
    ) {
      const admission = this.relocationRequestAdmission?.({ kind: 'actor', target: fence });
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
    const reporter = this.dispatchErrors;
    if (reporter?.captureEnabled() === true) {
      const flowEnabled = reporter.flow.flowCreationEnabled();
      const headerBytes = decodeMultipartApplicationParts(payloadFrame, copyPayloadBytes).at(0);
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
        actorId: fence.actor.actorId,
        packetName: header?.name,
        correlationId: header?.correlationId ?? record.correlation?.toString(),
        flowId: flow?.flowId,
        flowOrigin: flow?.flowOrigin,
        error
      });
    }
    if (request) throw error;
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
    const parts = decodeMultipartApplicationParts(payloadFrame, copyPayloadBytes);
    const retainedSource: RawServiceIngressRecord = {
      command: ingress.command,
      flags: ingress.flags,
      sourceRoutingId: ingress.sourceRoutingId,
      sourceNodeGeneration: ingress.sourceNodeGeneration,
      sourceRoute: ingress.sourceRoute,
      requestSequence: ingress.requestSequence,
      requestSource: ingress.requestSource,
      reply: ingress.reply,
      parts: []
    };
    const reply = request
      ? (localReply ?? this.replyPort(retainedSource, record.correlation))
      : undefined;
    const reject = (error: unknown): void => {
      if (reply === undefined) return;
      const terminal = failure(error);
      reply(terminal.terminalResult, terminal.failureCode);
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
      ingress.sourceRoutingId === this.nodeRid ? 'local' : 'remote',
      {
        get requestSource() {
          return retainedSource.requestSource;
        },
        target: fence,
        sourceNodeRid: ingress.sourceRoutingId,
        originalOperation: record.operation,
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
    const admission =
      request && wire.messageFollowHopCount === 0
        ? this.relocationRequestAdmission?.({ kind: 'spot', target: wire.target })
        : undefined;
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
          localReply(result.terminalResult, result.failureCode);
          return 'infrastructure';
        }
        target = current;
      }
      this.validateDirectSpotFence(target);
    }
    const queued = this.enqueueApplicationFrame(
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
      }
    );
    if (admission?.kind === 'spot' && confirmation !== undefined && queued === 'application') {
      const reject = (error?: unknown): false => {
        const terminal =
          localReply === undefined
            ? internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.SpotGenerationStale)
            : internalFrameworkWireReply(ZLinkFrameworkInternalErrorKind.RequestTargetNotFound);
        reply?.(terminal.terminalResult, terminal.failureCode);
        if (error !== undefined) this.reportRelocationAdmissionError(ingress, error);
        return false;
      };
      void Promise.resolve()
        .then(async () => {
          if (!(await admission.confirm(signal))) return reject();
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
    actor?: { readonly id: string; readonly header?: Buffer }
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
      messageKind:
        actor === undefined
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.ActorRequest,
      reason: ZLinkDispatchErrorReason.StaleTarget,
      action: ZLinkDispatchErrorAction.ReplyError,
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
      fence.targetNodeRid !== this.nodeRid ||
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
      fence.targetNodeRid !== this.nodeRid ||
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
      current.targetNodeRid !== this.nodeRid ||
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
      this.failExpiredSpotMessageFollow(state);
      return null;
    }
    return state;
  }

  private holdOrRelaySpotMessage(
    ingress: RawServiceIngressRecord,
    wire: ServiceSpotMessageFollowWire,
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
    state.queued.push({
      ingress: instance ? { ...retained, onAdmitted: undefined } : retained,
      wire,
      localReply,
      bytes
    });
    state.queuedCount += 1;
    state.queuedBytes += bytes;
    if (instance) ingress.onAdmitted?.();
    if (state.target !== undefined) void this.drainSpotMessageFollow(state);
    return 'application';
  }

  private restoreSpotMessageFollowRecord(
    retained: ServiceSpotMessageFollowRecord
  ): RawServicePumpResult {
    const { ingress, wire } = retained;
    if (wire.kind === 'instanceSpot') {
      const metadata = (ingress.flags & M6bServiceWireFlag.metadata) !== 0;
      return this.enqueueInstanceSpot(
        ingress,
        wire,
        ingress.parts[metadata ? 2 : 1]!,
        metadata ? ingress.parts[1] : undefined,
        retained.localReply
      );
    }
    this.validateDirectSpotFence(wire.target);
    return this.enqueueApplicationFrame(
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
    if (state.draining || state.target === undefined) return;
    state.draining = true;
    try {
      while (state.queuedCount > 0 && this.findSpotMessageFollow(state.source) === state) {
        const current = this.peekSpotMessageFollow(state)!;
        try {
          const metadata =
            (current.ingress.parts[0]![SERVICE_WIRE_FLAGS_OFFSET]! &
              M6bServiceWireFlag.metadata) !==
            0;
          const { wire } = current;
          const correlation = statefulCorrelation(wire);
          const metadataFrame = metadata ? current.ingress.parts[1] : undefined;
          const payloadFrame = current.ingress.parts[metadata ? 2 : 1]!;
          if (wire.kind === 'instanceSpot' && wire.operationKind === 'send') {
            await this.relayInstanceSpotOneWay(wire, state.target, 0, payloadFrame, metadataFrame);
            continue;
          }
          const hop = nextSpotMessageFollowHop(
            wire.kind === 'instanceSpot' ? 0 : wire.messageFollowHopCount
          );
          if (hop === undefined) {
            if (correlation !== undefined) {
              const result = failure(
                new ServiceStaleGenerationError('spot', state.source.spot.spotId)
              );
              (current.localReply ?? this.replyPort(current.ingress, correlation))(
                result.terminalResult,
                result.failureCode
              );
            }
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
                  metadata,
                  wire.instanceIntent
                )
              : encodeSpotHeader(
                  wire.kind,
                  wire.sourceSpotId,
                  state.target,
                  correlation,
                  wire.operation,
                  hop,
                  metadataFrame
                );
          const parts = [
            header,
            ...(metadataFrame === undefined ? [] : [metadataFrame]),
            payloadFrame
          ];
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
                  reply[0]!,
                  correlation,
                  'instanceSpotRequest',
                  reply.length >= 2
                );
                current.localReply(
                  terminal.terminalResult,
                  terminal.failureCode,
                  reply.length < 2 ? undefined : decodeApplicationPayload(reply[1])
                );
              }
            } catch (error) {
              const result = failure(error);
              (current.localReply ?? this.replyPort(current.ingress, correlation))(
                result.terminalResult,
                result.failureCode
              );
            }
          }
          await this.notifySpotMessageFollowSource(state, current);
        } finally {
          if (this.peekSpotMessageFollow(state) === current) {
            this.takeSpotMessageFollow(state);
          }
        }
      }
    } finally {
      state.draining = false;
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

  private failExpiredSpotMessageFollow(state: ServiceSpotMessageFollowState): void {
    this.removeSpotMessageFollow(state);
    while (state.queuedCount > 0) {
      const current = this.peekSpotMessageFollow(state)!;
      const correlation = statefulCorrelation(current.wire);
      if (current.wire.kind === 'instanceSpot' && current.wire.operationKind === 'send') {
        const spotId = state.source.spot.spotId;
        this.reportInstanceSpotDrop(current.wire, spotId, instanceSpotFollowUnavailable(spotId));
      } else if (correlation !== undefined) {
        const result = failure(new ServiceStaleGenerationError('spot', state.source.spot.spotId));
        (current.localReply ?? this.replyPort(current.ingress, correlation))(
          result.terminalResult,
          result.failureCode
        );
      }
      this.takeSpotMessageFollow(state);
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
    const local = actor.nodeRid === this.nodeRid ? this.registry.actor(actor.actorId) : undefined;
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
    const local = targetNodeRid === this.nodeRid ? this.registry.spot(spot.spotId) : undefined;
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
      route.targetNodeRid === targetNodeRid &&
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
    const local = targetNodeRid === this.nodeRid;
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
    if (requested.targetNodeRid === this.nodeRid) return this.acceptLocalSpotAuthority(requested);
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
      current.targetNodeRid === this.nodeRid &&
      current.targetNodeGeneration === this.nodeGeneration &&
      current.ownerLeaseGeneration === requested.ownerLeaseGeneration &&
      (current.spot.generation !== requested.spot.generation ||
        current.authorityOwnerGeneration === requested.authorityOwnerGeneration)
      ? current
      : undefined;
  }

  private ingressSourceGeneration(ingress: RawServiceIngressRecord): bigint {
    if (ingress.sourceNodeGeneration !== undefined) return ingress.sourceNodeGeneration;
    if (ingress.sourceRoutingId === this.nodeRid) return this.nodeGeneration;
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
      actor.nodeRid === this.nodeRid &&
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

function operationDeadline(deadlineUnixMs: bigint): {
  readonly signal: AbortSignal;
  close(): void;
} {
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
  return {
    signal: controller.signal,
    close: () => timeout?.cancel()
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

function lookupKindData(actor: ServiceActorState): ReceiveKindData {
  return {
    kind: 'actorLookupCompletion',
    location: actorLocation(actor)
  };
}

function actorLocation(actor: ServiceActorState): ActorLocation {
  return {
    actor: actor.ref,
    spotId: actor.spot.spotId,
    spotGeneration: actor.spot.generation,
    membershipEpoch: actor.membershipEpoch
  };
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
    left.sessionOwnerNodeRid === right.sessionOwnerNodeRid &&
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
    | 'sessionOwnerLeaseGeneration'
    | 'bindingGeneration'
  >
): string {
  return (
    `${actorKey(binding.actor)}\0${binding.sessionOwnerNodeRid}\0${encodeRoutingIdStorageHex(binding.sessionRid)}` +
    `\0${binding.sessionOwnerNodeGeneration ?? ''}` +
    `\0${binding.sessionOwnerId ?? ''}` +
    `\0${binding.sessionOwnerLeaseGeneration ?? ''}` +
    `\0${binding.bindingGeneration}`
  );
}

function exactRetiredDelivery(
  binding: ServiceSessionBinding,
  retired: ServiceRetiredBoundSessionRouteFence
): boolean {
  return (
    routingIdsEqual(binding.sessionRid, retired.sessionRid) &&
    routingIdsEqual(binding.sessionOwnerNodeRid, retired.sessionOwnerNodeRid) &&
    binding.sessionOwnerNodeGeneration === retired.sessionOwnerNodeGeneration &&
    binding.sessionOwnerId === retired.sessionOwnerId &&
    binding.sessionOwnerLeaseGeneration === retired.sessionOwnerLeaseGeneration &&
    binding.bindingGeneration === retired.retiredBindingGeneration
  );
}

function replacementNoticeKey(
  record: Extract<ServiceStatefulWireRecord, { readonly kind: 'boundSessionReplaced' }>
): string {
  return (
    `${actorKey(record.actorAuthority.actor)}\0${record.retiredSession.sessionOwnerNodeRid}` +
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

function sameActorRef(left: ServiceActorRef, right: ServiceActorRef): boolean {
  return (
    left.nodeRid === right.nodeRid &&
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

function shareIngressOwnership(record: RawServiceIngressRecord): RawServiceIngressRecord {
  // Raw binding ingress already owns stable Buffer values. Relocation follow
  // queues retain the same record until the route decision completes.
  const applicationJobOwner = requireApplicationJobOwner(record).retain();
  return { ...record, applicationJobOwner };
}

function requireApplicationJobOwner(
  record: RawServiceIngressRecord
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

function matchesExpectedInstanceRoute(
  current: ServiceInstanceRouteFence | undefined,
  expected: ServiceInstanceRouteFence | null | undefined
): boolean {
  if (expected === undefined) return true;
  return expected === null
    ? current === undefined
    : current !== undefined && sameInstanceRoute(current, expected);
}

function sameInstanceRoute(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return (
    left.targetNodeRid === right.targetNodeRid &&
    left.targetNodeGeneration === right.targetNodeGeneration &&
    left.targetSpotId === right.targetSpotId &&
    left.objectGeneration === right.objectGeneration &&
    left.ownerId === right.ownerId &&
    left.authorityOwnerGeneration === right.authorityOwnerGeneration &&
    left.leaseGeneration === right.leaseGeneration &&
    left.storeVersion === right.storeVersion
  );
}

function sameInstanceOwnerIdentity(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return (
    left.targetNodeRid === right.targetNodeRid &&
    left.targetNodeGeneration === right.targetNodeGeneration &&
    left.targetSpotId === right.targetSpotId &&
    left.objectGeneration === right.objectGeneration &&
    left.ownerId === right.ownerId &&
    left.authorityOwnerGeneration === right.authorityOwnerGeneration &&
    left.leaseGeneration === right.leaseGeneration
  );
}

function sameInstanceApplicationOwner(
  left: ServiceInstanceRouteFence,
  right: ServiceInstanceRouteFence
): boolean {
  return (
    left.targetNodeRid === right.targetNodeRid &&
    left.targetNodeGeneration === right.targetNodeGeneration &&
    left.targetSpotId === right.targetSpotId &&
    left.ownerId === right.ownerId &&
    left.leaseGeneration === right.leaseGeneration
  );
}

function matchesExpectedDirectSpotRoute(
  current: ServiceDirectSpotRouteFence | undefined,
  expected: ServiceDirectSpotRouteFence | null
): boolean {
  return expected === null
    ? current === undefined
    : current !== undefined && sameDirectSpotRoute(current, expected);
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
    targetNodeRid: String(authority.allocation.descriptor.rid),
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
    current.targetNodeRid === source.targetNodeRid &&
    current.targetNodeGeneration === source.targetNodeGeneration &&
    current.authorityOwnerGeneration === source.authorityOwnerGeneration &&
    current.ownerLeaseGeneration === source.ownerLeaseGeneration
  );
}

function sameDirectSpotRouteIdentity(
  left: ServiceSpotRouteFence,
  right: ServiceSpotRouteFence
): boolean {
  return sameDirectSpotOwnerIdentity(left, right) && left.spot.generation === right.spot.generation;
}

function sameDirectSpotOwnerIdentity(
  left: ServiceSpotRouteFence,
  right: ServiceSpotRouteFence
): boolean {
  return (
    left.spot.spotId === right.spot.spotId &&
    left.targetNodeRid === right.targetNodeRid &&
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
    route.targetNodeRid === nodeRid &&
    route.targetNodeGeneration === nodeGeneration &&
    route.targetSpotId === spot.ref.spotId &&
    route.objectGeneration === spot.ref.generation &&
    route.authorityOwnerGeneration === spot.authorityOwnerGeneration
  );
}

function instanceOperationKey(
  record: Extract<ServiceStatefulWireRecord, { readonly kind: 'instanceSpot' }>
): string {
  return (
    `${record.sourceNodeRid}\0${record.sourceNodeGeneration}\0` +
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

function copyRetainedServiceFrames(parts: readonly Uint8Array[]): Buffer[] {
  return parts.map((part) => copyPayloadBytes(part));
}

/**
 * The generated command-28 decoder is the canonical wire authority.  Keep
 * the stateful mailbox's internal record shape as an adapter only; it must
 * not re-parse the canonical bytes with the legacy hand-written decoder.
 */
function statefulActorJoinFromCanonical(
  value: ActorJoin28
): Extract<ServiceStatefulWireRecord, { readonly kind: 'actorJoin' }> {
  return {
    kind: 'actorJoin',
    correlation: value.correlation,
    actor: {
      actor: {
        actorId: value.actor.id,
        generation: value.actor.generation,
        nodeRid: decodeCanonicalRoutingId(value.actor.targetNodeRid)
      },
      targetNodeGeneration: value.actor.targetNodeGeneration,
      authorityOwnerGeneration: value.actor.expectedAuthorityOwnerGeneration,
      ownerLeaseGeneration: value.actor.expectedOwnerLeaseGeneration
    },
    entry: value.entry,
    target: {
      spot: {
        spotId: value.targetSpot.id,
        generation: value.targetSpot.generation
      },
      targetNodeRid: decodeCanonicalRoutingId(value.targetSpot.targetNodeRid),
      targetNodeGeneration: value.targetSpot.targetNodeGeneration,
      authorityOwnerGeneration: value.targetSpot.expectedAuthorityOwnerGeneration,
      ownerLeaseGeneration: value.targetSpot.expectedOwnerLeaseGeneration
    }
  };
}

function decodeCanonicalRoutingId(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('utf8');
}

function instanceOperationParts(
  headerAndPayload: readonly Buffer[],
  metadataFrame?: Uint8Array
): readonly Buffer[] {
  if (headerAndPayload.length !== 2) {
    throw new TypeError('Instance operation requires one header and one payload frame.');
  }
  if (metadataFrame === undefined) return headerAndPayload;
  return [headerAndPayload[0]!, validateServiceMetadataFrame(metadataFrame), headerAndPayload[1]!];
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
    command === M6bServiceWireCommand.replyRelay ||
    command === M6bServiceWireCommand.relocationCutover
  ) {
    return false;
  }
  if (
    command < M6bServiceWireCommand.spotSend ||
    (command > M6bServiceWireCommand.instanceSpot &&
      command !== M6bServiceWireCommand.userSpotCreate &&
      command !== M6bServiceWireCommand.userSpotClose &&
      command !== M6bServiceWireCommand.actorCreate &&
      command !== M6bServiceWireCommand.messageFollow &&
      command !== M6bServiceWireCommand.instanceSpotFollow &&
      command !== M6bServiceWireCommand.boundSessionReplaced &&
      command !== M6bServiceWireCommand.boundSessionClose)
  ) {
    return false;
  }
  return true;
}
