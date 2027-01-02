import { BOUNDS, COMMANDS } from '../protocol/generated/service_wire_validator.generated';
import { awaitWithAbort, isAbortError } from '../abort';
import { scheduleDeadline } from '../execution/deadline-timer';
import { logDiagnostic, type ZLinkDiagnosticLease } from '../diagnostics/diagnostic-log';
import {
  relocationReplyDataLost,
  type RelocationReplyDelivery,
  type RelocationReplyIdentity
} from '../locations/relocation-reply-record';
import type { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation } from '../foundation/operation-registry';
import { inspectRuntime } from '../internal-observation';
import { readActorReply } from '../actors/actor-client';
import { encodeActorReply } from '../actors/actor-reply';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { dispatchReasonFromError } from '../diagnostics/dispatch-error-details';
import { boundSessionErrorPayload } from '../streams/bound-session-response-target';
import {
  decodeActorRequestDeadlineUnixMs,
  decodeStreamHeader,
  ZLinkStreamMessageKind
} from '../streams/protocol';
import { encodeMultipartPayload, decodeMultipartParts } from '../foundation/service-wire-m6a-codec';
import {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS
} from '../foundation/service-wire-constants';
import { OperationTimeoutError } from '../foundation/operation-registry';
import { durableRequestCanReplay } from '../foundation/durable-service-request';
import { UINT64_MAX, ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import {
  type RoutingId,
  type Type,
  type ZLinkActor,
  type ZLinkActorRelocationAdapter,
  type ZLinkInstanceSpot,
  type ZLinkMeshNodeDescriptor,
  type ZLinkSpot,
  type ZLinkSpotRelocationAdapter,
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkObjectRole,
  ZLinkSpotKind,
  ZLinkSpotRelocationCoordinationMode,
  ZLinkSpotRelocationReadyOutcome,
  ZLinkUserSpotExecutionMode
} from '../../contracts';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';

import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import type { ZLinkActivationAdmission } from '../activation-admission';
import type { DefaultZLinkActorManager } from '../actors';
import { decodeActorAuthorityIdentity } from '../actors/actor-authority-publication';
import {
  handoffFailure,
  originalHandoffRequestSource,
  type ZLinkActorHandoffPacket,
  type ZLinkActorHandoffResult
} from '../actors/actor-handoff';
import { createInitialActorMessageFollowContext } from '../actors/actor-message-follow-context';
import type { ZLinkActorJoinRelocation } from '../actors/actor-join-relocation';
import {
  toFrameworkActorRef,
  type ZLinkActorRuntimeState,
  type ZLinkRemoteBoundSessionTarget
} from '../actors/actor-runtime-state';
import { decodeRelocatedSpotRecord } from '../backend/node/node-raw-mesh-backend';
import { ZLinkBufferMessage } from '../backend/runtime-message';
import type { ZLinkBackendMeshNode, ZLinkMeshCompletionTable } from '../backend';
import { RequestResult, SubmitResult, ZLinkBackendResultError } from '../backend/runtime-values';
import type { ZLinkFrameworkRegistration } from '../configuration';
import {
  type ZLinkRuntimeEventPublisher,
  type ZLinkRelocationMetricOperation,
  type ZLinkRuntimeMetrics,
  isRelocationDebugEnabled,
  relocationDebug
} from '../diagnostics';

import { METRIC_NAMES, MILLISECONDS_PER_SECOND } from '../diagnostics/runtime-metrics';
import {
  traceSessionBindingControlDrop,
  flowIfEnabled,
  type ZLinkMessageFlowTracer
} from '../diagnostics/message-flow';
import { currentFlowContext } from '../diagnostics/flow-context';
import { isStructuralGuardEnabled, trackDiagnosticCompletion } from '../execution/state-lane';
import {
  RECREATE_RELOCATION_CONTENT_TYPE,
  SNAPSHOT_RELOCATION_CONTENT_TYPE,
  projectCanonicalActorJoinRecovery,
  captureCanonicalActorJoinRecoverySavedWork,
  type CanonicalActorJoinRecovery
} from '../foundation/actor-join-recovery-codec';
import { OPERATION_IDENTITY_BYTES } from '../foundation/operation-identity';
import { projectRelocationAuthorityPayload } from '../locations/authority-payload-projection';
import { LOCATION_STORE_WRITE_CONCURRENCY } from '../locations/parallel-for-each';
import {
  ServiceMaintenanceRuntime,
  type ServiceRelocationUnit
} from '../foundation/service-maintenance-runtime';
import {
  ServiceRelocationAggregateCommitter,
  serviceRelocationRepresentativeAuthorityKey,
  type ServiceRelocationAggregateParticipantPlan,
  type ServiceRelocationAggregatePlan,
  type ServicePreparedRelocationAggregate
} from '../foundation/service-relocation-aggregate-committer';
import {
  markActorJoinSourcePreserved,
  ServiceRelocationAuthorityError,
  ServiceRelocationAuthorityUnsettledAtStopError,
  ServiceRelocationPostCommitError
} from '../foundation/service-relocation-coordinator';
import {
  ServiceRelocationObjectCaptureOwner,
  ServiceRelocationObjectRestoreOwner,
  type ServiceCapturedObjectRelocation,
  type ServiceObjectRelocationStaging,
  type ServiceRelocationCaptureUnit,
  type ServiceRelocationHiddenObject,
  type ServiceRelocationTargetObjectPort
} from '../foundation/service-relocation-object-owner';
import {
  RELOCATION_CAPTURED_PHASE,
  ServiceRelocationAuthorityPayloadCodec,
  computeBoundaryChecksum,
  createServiceRelocationStreamDecoder,
  encodeServiceRelocationEnvelope,
  serviceRelocationAuthorityApplicationPayload,
  serviceRelocationIdFromWire,
  type ServiceRelocationEnvelope,
  type ServiceRelocationMembership,
  type ServiceRelocationParticipant,
  type ServiceRelocationQueuedMessage,
  type ServiceRelocationTimer
} from '../foundation/service-relocation-runtime';
import { decodeServiceClosingSpotAuthority } from '../foundation/service-authority-payload-codec';
import {
  MeshPeerRuntimeState,
  ReceiveKind,
  ReadyDomain,
  ReadyOwnerKind,
  type ReceiveRecord
} from '../foundation/service-runtime-contracts';
import {
  instanceRouteFromAuthority,
  namesRelocationSource,
  sessionOwnerFenceMatches,
  type ServiceRelocatedOwner,
  type ServiceRelocationConfirmation,
  type ServiceRelocationRequest,
  type ServiceRelocationRequestAdmission,
  type ServiceSpotMessageFollowSeal,
  type ServiceSpotTargetAdmission,
  type ServiceStatefulMailboxData
} from '../foundation/service-stateful-runtime';
import {
  decodeMaintenanceReplyRelay,
  encodeMaintenanceRelocationData,
  projectMaintenanceRelocationControl,
  projectMaintenanceReplyRelay,
  projectMaintenanceReplyRelayAck,
  projectSessionRelocationRoute,
  projectSessionRelocationSeal,
  projectSessionRelocationSealed,
  encodeMaintenanceRelocationFrames,
  encodeMaintenanceReplyRelay,
  encodeMaintenanceReplyRelayAck,
  encodeServiceWireFrozenActorApplicationRecord,
  encodeSessionRelocationRoute,
  encodeSessionRelocationSeal,
  encodeSessionRelocationSealed,
  serviceSessionRelocationIdentityKey,
  type ServiceMaintenanceRelocationCutover,
  type ServiceMaintenanceRelocationData,
  type ServiceMaintenanceRelocationFailed,
  type ServiceMaintenanceRelocationPrepare,
  type ServiceMaintenanceRelocationReady,
  type ServiceMaintenanceRelocationState,
  type ServiceMaintenanceReplyRelay,
  type ServiceMaintenanceReplyRelayAck,
  type ServiceSessionRelocationRoute,
  type ServiceSessionRelocationSeal,
  type ServiceSessionRelocationSealed,
  type ServiceWireOperationId,
  type ServiceWireFrozenRecord,
  type ServiceWireRelocationCoordinatorFence,
  type ServiceWireRelocationObject,
  type ServiceWireRelocationTarget,
  type ServiceWireRequestSourceFence
} from '../foundation/service-stateful-wire-codec';
import {
  serviceWireCase,
  ServiceWireFrameworkErrorCode
} from '../foundation/service-wire-constants';
import { ServiceWireProtocolError } from '../foundation/service-wire-m6a-codec';
import { encodeServiceRecord, type ServiceWireValue } from '../foundation/service-wire-protobuf';
import type { zlink } from '../protocol/generated/service-wire-v1';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  frameworkRelocationFailureCode,
  internalFrameworkErrorKindFromWireFailureCode,
  internalFrameworkWireReply,
  requestResultToPublicErrorKind
} from '../framework-errors-internal';
import {
  compareInventoryAuthorityKeys,
  encodeMembershipMutation,
  standaloneActorInventoryDigest,
  isAggregateInventoryFailure,
  type StoredAggregateInventoryEntry
} from '../locations/aggregate-inventory-store';
import { decodeAuthorityKey, encodeAuthorityKey } from '../locations/authority-key-codec';
import { hasReachedAuthorityRelocationPhase } from '../locations/authority-relocation-record';
import {
  isIndeterminateLocationStoreFailure,
  throwIfOperationExpired
} from '../locations/location-store-failure';
import type { ZLinkDomainLocationStore as ZLinkLocationStore } from '../locations/domain-store-contract';
import type {
  ZLinkAggregateFence,
  ZLinkAggregateId,
  ZLinkAuthorityScanCursor,
  ZLinkAuthorityKey,
  ZLinkAuthorityMutation,
  ZLinkAuthorityReadResult,
  ZLinkAuthoritySnapshot,
  ZLinkCapacityVector,
  ZLinkLocationOwnerToken
} from '../locations/internal-location-contracts';
import { ZLINK_PROVIDER_MAX_PAGE_SIZE } from '../../contracts/Locations/Stores';
import type { ZLinkLocationLifecycle } from '../locations/lifecycle';
import type { ZLinkTrackedInstanceAuthority } from '../locations/spot-location-claims';
import { decodeRoutingId, encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import type { DefaultZLinkSpotManager } from '../spots';
import type { ZLinkSpotActivation } from '../spots/spot-activation-state';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import { createProviderInstance } from '../spots/spot-provider';
import { decodeHandoffBacklog } from '../spots/spot-remote-codec';
import {
  committedActorOwnerFence,
  SessionRouteAuthorityCheckError,
  SessionRoutePreSendError,
  type ZLinkActorTransferRuntime
} from './actor-transfer-runtime';
import type { BoundSessionKey } from '../foundation/bound-session-order';
import { BoundedReplayMap } from './bounded-replay-map';
import {
  ZLinkRelocationInFlightBudget,
  ZLinkRelocationPayloadAssembly,
  effectiveActorJoinChunkLimitBytes,
  effectiveRelocationBudgetBytes,
  planRelocationChunks,
  relocationChunkAt
} from './relocation-direct-transfer';
import {
  ZLINK_INTERNAL_RELOCATION_INTEGRITY_FAULT_GATE,
  type ZLinkInternalRelocationIntegrityFaultGate
} from './relocation-integrity-fault-gate';
import {
  captureRelocationAdapterState,
  restoreRelocationAdapterState,
  type ZLinkRelocationStateAdapterLike
} from './relocation-state-adapter';
import {
  decodeServiceRelocationControlResponse,
  encodeServiceRelocationControlRequest,
  encodeServiceRelocationControlResponse,
  type ZLinkServiceRelocationControlRequest,
  type ZLinkServiceRelocationControlResponse
} from './service-relocation-control';

const RELOCATION_AUTHORITY_RETRY_DELAY_MS = 25;
const FIRST_TARGET_ATTEMPT_GENERATION = 1n;

const RELOCATION_AUTHORITY_POLL_INTERVAL_MS = 10;

const REPLY_RELAY_RESEND_DELAY_MS = 250;
const TRANSIENT_RELOCATION_REPLY_IO_ERROR_CODES = new Set([
  'EIO',
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EPIPE'
]);

const RELOCATION_ABORTABLE_OPERATION_TIMEOUT_MS = 24 * 60 * 60 * 1000;

const RELOCATION_OPERATION_TIMEOUT_MS = 30_000;

const relocationUnitOutcome = new AsyncLocalStorage<{ skipped: boolean }>();

class ServiceRelocationDiscardedObjectError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ServiceRelocationDiscardedObjectError';
  }
}

class ServiceRelocationObjectClosingError extends ZLinkFrameworkException {
  constructor(message: string) {
    super(ZLinkFrameworkErrorKind.Unavailable, message, true);
    this.name = 'ServiceRelocationObjectClosingError';
  }
}

type ActorLeftRecord = {
  readonly [
    Field in Exclude<keyof zlink.framework.service.v1.ActorLeft.$Properties, '$unknowns'>
  ]-?: string extends zlink.framework.service.v1.ActorLeft.$Properties[Field] ? string : bigint;
};
type PreviousActorMembership = Pick<
  ActorLeftRecord,
  'previousMembershipSpotId' | 'previousMembershipSpotObjectGeneration'
>;

const actorRetireCommand = serviceWireCase(COMMANDS.actor_left);
const sessionRelocationSealCommand = serviceWireCase(COMMANDS.session_relocation_seal);
const replyRelayCommand = serviceWireCase(COMMANDS.reply_relay);

/** Controls whose completion the receive dispatcher must not wait for. */
export function completesAfterReceive(command: unknown): boolean {
  return command === replyRelayCommand || command === sessionRelocationSealCommand;
}

export class ZLinkRelocationStateIncompatibleError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ZLinkRelocationStateIncompatibleError';
  }
}

export class ZLinkRelocationDisabledError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ZLinkRelocationDisabledError';
  }
}

const RELOCATION_PARTICIPANT_STATE_LIMIT_BYTES = BOUNDS.relocationParticipantStateBytes;
const RELOCATION_TARGET_TOMBSTONE_LIMIT = 1024;
const RELOCATION_OPERATION_RETENTION_MS = 5 * 60_000;
const SERVICE_CONTROL_TERMINAL_CAPACITY = 4096;
const INITIAL_MEMBERSHIP_EPOCH = 1n;

interface ZLinkHostRelocationOptions {
  readonly diagnosticLease?: ZLinkDiagnosticLease;
  readonly requests: RequestRuntime;
  readonly flowCreationEnabled?: () => boolean;
  readonly messageFlow?: () => ZLinkMessageFlowTracer | undefined;
  readonly dispatchErrors?: () => ZLinkDispatchErrorReporter;
  readonly registration: ZLinkFrameworkRegistration;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly ownerLeaseRenewTimeoutMs?: number;
  readonly locationStore: () => ZLinkLocationStore | undefined;
  readonly currentOwner: () => ZLinkLocationOwnerToken | undefined;
  /** The lease before the current one that a Session fence may still carry. */
  readonly previousOwnerLeaseGeneration?: () => bigint | undefined;
  readonly shutdownRequested?: () => AbortSignal;
  readonly cleanupLeaseUsable?: () => boolean;
  readonly shutdownDeadline?: () => AbortSignal | undefined;
  readonly requestPeerReconcile?: (meshName: string, peerRid: string) => Promise<void>;
  readonly sourceQuiescenceChanged?: () => void;
  readonly liveDescriptors: (
    meshName: string,
    signal?: AbortSignal
  ) => Promise<readonly ZLinkMeshNodeDescriptor[]>;
  readonly localDescriptor?: (meshName: string) => ZLinkMeshNodeDescriptor | undefined;
  readonly meshNode: (meshName: string) => ZLinkBackendMeshNode | undefined;
  readonly completions: (meshName: string) => ZLinkMeshCompletionTable | undefined;
  readonly spotManager: () => DefaultZLinkSpotManager | undefined;
  readonly acquireSpotReplayPermit?: (
    payloadBytes: number
  ) => ReturnType<NonNullable<ServiceSpotTargetAdmission['preparePermit']>>;
  readonly ensureEntryActivation?: (meshName: string) => Promise<void>;
  readonly actorManager: () => DefaultZLinkActorManager | undefined;
  readonly actorTransfer: ZLinkActorTransferRuntime;
  readonly boundSessionRelocation?: {
    receiveSeal(
      value: ServiceSessionRelocationSeal,
      signal?: AbortSignal,
      onInstalled?: () => void
    ): Promise<ServiceSessionRelocationSealed | undefined>;
    receiveRoute(value: ServiceSessionRelocationRoute): Promise<void>;
    clear?(): void | Promise<void>;
  };
  readonly trackInstanceSpot?: (input: ZLinkTrackedInstanceAuthority) => void;
  readonly confirmAuthority?: ZLinkLocationLifecycle['confirmAuthority'];
  readonly forgetSpotAuthority?: ZLinkLocationLifecycle['forgetSpotAuthority'];
  readonly writeAuthority?: ZLinkLocationLifecycle['writeAuthority'];
  readonly readBackAuthority?: ZLinkLocationLifecycle['readBackAuthority'];
  readonly observeActorAuthorityVersion?: (actorId: string, storeVersion: string) => void;
  readonly runtimeEventPublisher?: ZLinkRuntimeEventPublisher;
  readonly metrics?: ZLinkRuntimeMetrics;
  readonly activationAdmission?: ZLinkActivationAdmission;
}

interface RelocationTargetRequirement {
  readonly objectKind: 'actor' | 'user_spot' | 'instance_spot';
  readonly stableType: string;
  readonly policy: 'disabled' | 'recreate' | 'snapshot';
  readonly count: number;
}

interface LocalHiddenBase extends ServiceRelocationHiddenObject {
  readonly participant: ServiceRelocationParticipant;
  initialized: boolean;
  targetAuthorityOwnerGeneration?: bigint;
}

interface LocalActorHidden extends LocalHiddenBase {
  readonly actor: ZLinkActor;
  readonly activation?: undefined;
  readonly cancelIngress?: (reason?: unknown) => void;
  replayStart?: Promise<void>;
  onReplayResult?: (
    packet: ZLinkActorHandoffPacket,
    result: ZLinkActorHandoffResult
  ) => Promise<void>;
  readonly replayPackets: ZLinkActorHandoffPacket[];
}

interface LocalSpotHidden extends LocalHiddenBase {
  readonly actor?: undefined;
  readonly activation: ZLinkSpotActivation;
  readonly cancelIngress?: undefined;
  /** Queues the inherited messages of a User Spot, then opens its subscriptions. */
  readonly openIngress?: () => void;
  /** Ends the wait of the inherited messages with the target commit or the discard. */
  confirmReplay?: (committed: boolean) => void;
  replayCompletion?: Promise<void>;
  onReplayResult?: (
    record: ServiceWireFrozenRecord,
    sequence: bigint,
    result: Parameters<NonNullable<ServiceStatefulMailboxData['reply']>>
  ) => Promise<void>;
  readonly replayPackets: ServiceWireFrozenRecord[];
}

type LocalHidden = LocalActorHidden | LocalSpotHidden;

type CleanupParticipant = Pick<
  ServiceRelocationEnvelope['participants'][number],
  'key' | 'objectKind'
>;

interface LocalStage {
  committedRows?: Map<string, ZLinkAuthoritySnapshot>;
  pendingCleanup?: Map<string, CleanupParticipant>;
  readonly offer: TargetRelocationOffer;
  readonly owner: ServiceRelocationObjectRestoreOwner<LocalHidden>;
  readonly staging: ServiceObjectRelocationStaging<LocalHidden>;
  phase: 'ready' | 'finalizing' | 'committed' | 'open' | 'failed';
  lane: Promise<unknown>;
  cutoverReceived: boolean;
  /** Boundary relay records buffered until cutover (or fallback) applies them. */
  readonly boundaryRelay: ServiceMaintenanceRelocationData[];
  /** Set once cutover verified: the relay joined the saved work and direct ingress opened. */
  ingress?: Promise<void>;
  fallback?: ReturnType<typeof scheduleDeadline>;
  finalize?: Promise<void>;
  terminal?: Promise<void>;
  /** Tells the records that the source relayed under its own owner whether this stage committed. */
  outcome?: { readonly committed: Promise<boolean>; settle(committed: boolean): void };
  /** The Restore's activation admission (MeshNode §5.1); held until target commit or abort. */
  readonly releaseActivation: () => void;
  readonly releaseJoinAdmission: () => void;
}

interface TargetPayloadAssembly {
  readonly prepare: ServiceMaintenanceRelocationPrepare;
  readonly fingerprint: string;
  readonly authenticatedSourceNodeRid: string;
  readonly assembly: ZLinkRelocationPayloadAssembly<ServiceRelocationEnvelope>;
}

/** One authority read decides commit and the snapshots eligible for Follow. */
type SourceAuthorityCommit = {
  readonly kind: 'target';
  readonly followAuthorities: ReadonlyMap<string, ZLinkAuthoritySnapshot>;
};

interface SourceCutoverWindow {
  readonly meshName: string;
  readonly targetNodeRid: RoutingId;
  /** Boundary batch frames plus the cutover frame, retained until authority settlement. */
  frames?: readonly (Uint8Array | readonly Uint8Array[])[];
  /** The ready route used to submit the retained batch. */
  submittedRouteGeneration?: bigint;
  readonly cutoverSubmittedAtMs: number;
  followTimer?: ReturnType<typeof scheduleDeadline>;
  windowClosed: boolean;
  followExpired: boolean;
}

type TargetRelocationInventory =
  readonly StoredAggregateInventoryEntry[] | { readonly standalone: ZLinkAuthoritySnapshot };

interface StandaloneActorReservation {
  readonly plan: Pick<
    ServiceRelocationAggregatePlan,
    'targetDescriptor' | 'targetDescriptorLifecycleGeneration' | 'targetOwner'
  >;
  readonly actor: {
    readonly key: ZLinkAuthorityKey;
    readonly expected: ZLinkAuthoritySnapshot;
    readonly membership: NonNullable<ReturnType<typeof actorMembershipTarget>>;
  };
}

type StandaloneActorPublication = StandaloneActorReservation['actor'] & {
  readonly targetAuthorityPayload: Uint8Array;
};

interface TargetRelocationReservation {
  readonly plan: Pick<
    ServiceRelocationAggregatePlan,
    'targetDescriptor' | 'targetDescriptorLifecycleGeneration' | 'targetOwner'
  >;
  readonly prepared: ServicePreparedRelocationAggregate | StandaloneActorReservation;
}

interface TargetRelocationOffer {
  readonly prepare: ServiceMaintenanceRelocationPrepare;
  readonly prepareFingerprint: string;
  readonly authenticatedSourceNodeRid: string;
  readonly envelope: ServiceRelocationEnvelope;
  readonly reservation: TargetRelocationReservation;
}

interface TargetPrepareOperation {
  participants?: ServiceRelocationEnvelope['participants'];
  readonly fingerprint: string;
  readonly promise: Promise<ServiceMaintenanceRelocationReady>;
}

interface SourceActorSession {
  readonly state: ZLinkActorRuntimeState;
  readonly actor: ZLinkActor;
  readonly prepared: Awaited<ReturnType<ZLinkActorTransferRuntime['prepareMaintenanceSession']>>;
}

interface SourceActorJoinProfile {
  readonly actor: ZLinkActor;
  readonly state: ZLinkActorRuntimeState;
  readonly sourceActorRef: NonNullable<ZLinkActorRuntimeState['nativeActorRef']>;
  readonly sourceSpotId: RoutingId | undefined;
  readonly targetSpotId: RoutingId;
  readonly targetNodeRid: RoutingId;
  readonly targetNodeGeneration: bigint;
  readonly relocationContentType: string;
  readonly operationId: Parameters<ZLinkActorJoinRelocation['relocateActorJoin']>[0]['operationId'];
  readonly completionRequested: boolean;
  readonly canonicalRecovery?: NonNullable<
    Parameters<ZLinkActorJoinRelocation['relocateActorJoin']>[0]['canonicalRecovery']
  >;
  readonly relayReady: () => void;
  readonly ready: Promise<void>;
  readonly resolveReady: (failure?: ServiceRelocationPostCommitError) => void;
  readonly releaseClaim?: () => void;
  sourcePreservedNotified?: boolean;
  sourceMembership?: PreviousActorMembership;
  sourceAuthorityOwnerGeneration?: bigint;
  /** Monotonic time when the matching actorLeft (29) of the target first arrived. */
  targetLeaveArrivedAtMs?: number;
  retirement?: Promise<void>;
}

interface PendingRelocationReplyRelay {
  readonly expectedRequestSource: ServiceWireRequestSourceFence;
  readonly resolve: (delivery: RelocationReplyDelivery | undefined) => void;
  readonly reject: (error: unknown) => void;
  timer?: ReturnType<typeof setTimeout>;
}

interface PendingSessionRelocation {
  readonly targetNodeRid: string;
  readonly request: ServiceSessionRelocationSeal;
  submitted: boolean;
  readonly requestFingerprint: string;
  readonly promise: Promise<ServiceSessionRelocationSealed>;
  readonly resolve: (response: ServiceSessionRelocationSealed) => void;
  readonly reject: (error: unknown) => void;
  deadlineTimer?: ReturnType<typeof scheduleDeadline>;
}

interface TerminalSessionRelocationControl {
  readonly targetNodeRid: string;
  readonly requestFingerprint: string;
  readonly response: ServiceSessionRelocationSealed;
}

/** Production host bridge from Retire inventory to remote RouteMesh owners. */
export class ZLinkHostServiceRelocationRuntime implements ZLinkActorJoinRelocation {
  [inspectRuntime]() {
    const sourceWindow = this.sourceCutoverWindows.values().next().value;
    return Object.freeze({
      targetStages: this.targetStages.size,
      targetAssemblies: this.targetAssemblies.size,
      pendingReplyRelays: this.pendingReplyRelays.size,
      sourceActorJoinProfiles: this.sourceActorJoinProfiles.size,
      sourceCutoverWindow:
        sourceWindow === undefined
          ? undefined
          : Object.freeze({
              get frameCount() {
                return sourceWindow.frames?.length;
              }
            }),
      terminalTargets: [...this.terminalTargets].length
    });
  }

  readonly targetStages = new Map<string, LocalStage>();
  private readonly activeActorJoinFinalizations = new Map<string, LocalStage>();
  private readonly terminalTargets = new BoundedReplayMap<
    string,
    { fingerprint: string; discarded: boolean }
  >(RELOCATION_TARGET_TOMBSTONE_LIMIT);
  readonly targetPrepareOperations = new Map<string, TargetPrepareOperation>();
  private readonly pendingReplyRelays = new Map<string, PendingRelocationReplyRelay>();
  readonly waitingSessionSeals = new Map<string, ServiceSessionRelocationSeal>();
  readonly pendingSessionRelocations = new Map<string, PendingSessionRelocation>();
  private readonly terminalSessionRelocations = new BoundedReplayMap<
    string,
    TerminalSessionRelocationControl
  >(SERVICE_CONTROL_TERMINAL_CAPACITY);
  private readonly sourceRelocationIds = new Set<string>();
  readonly targetAssemblies = new Map<string, TargetPayloadAssembly>();
  /**
   * Terminal restore failures (assembly/checksum/factory/restore error): the
   * target already sent relocationFailed (command 53) once. An exact-identity
   * Prepare resend replays the stored response rather than retrying the
   * restore. A different exact identity never changes this entry (spec 28 §4.3).
   */
  private readonly targetReadyFailures = new Map<
    string,
    { readonly fingerprint: string; readonly response: ServiceMaintenanceRelocationFailed }
  >();
  private readonly sourceCutoverWindows = new Map<string, SourceCutoverWindow>();
  private readonly peerPayloadBudgets = new Map<string, ZLinkRelocationInFlightBudget>();
  private nodePayloadBudget?: ZLinkRelocationInFlightBudget;
  private readonly sourceActorJoinProfiles = new Map<string, SourceActorJoinProfile>();
  readonly codec = new ServiceRelocationAuthorityPayloadCodec();
  /**
   * Set once dispose() starts tearing assemblies down. A payload() rejection
   * observed after this point is the shutdown itself, not a chunk-assembly or
   * checksum integrity failure — it must not be reported as DataLost(35).
   */
  private disposed = false;
  private readonly cleanupStop = new AbortController();
  // Only a failed participant registers a continuation. Renewal never awaits its Store work.
  private readonly pendingCleanup = new Set<() => void>();

  retryCommittedCleanup(): void {
    for (const retry of this.pendingCleanup) retry();
  }

  stopCommittedCleanup(): void {
    this.cleanupStop.abort();
    this.retryCommittedCleanup();
  }

  private readonly targetPreparationStop = new AbortController();
  private readonly targetPublicationStop = new AbortController();
  private readonly targetAborts = new Set<Promise<void>>();

  constructor(readonly options: ZLinkHostRelocationOptions) {}

  private diagnostic(
    level: Parameters<typeof logDiagnostic>[1],
    marker: string,
    entry?: Parameters<typeof logDiagnostic>[4]
  ): void {
    logDiagnostic(this.options.diagnosticLease?.(), level, 'relocation', marker, entry);
  }

  private reportPublicationClearFailure(
    meshName: string | undefined,
    entry: Parameters<typeof logDiagnostic>[4]
  ): void {
    this.diagnostic('warn', '[zlink.runtime.relocation.publication_clear_failed]', entry);
    this.options.metrics?.count(
      'zlink.relocation.publication_clear_failed',
      1,
      meshName === undefined ? undefined : { mesh_name: meshName }
    );
  }

  async hasUnfinishedRelocation(signal?: AbortSignal): Promise<boolean> {
    if (this.pendingCleanup.size > 0 || this.targetStages.size > 0) return true;
    const store = this.options.locationStore();
    const owner = this.options.currentOwner();
    if (store === undefined || owner === undefined) return false;
    let cursor: ZLinkAuthorityScanCursor | undefined;
    for (;;) {
      const page = await store.listAuthorities('', cursor, ZLINK_PROVIDER_MAX_PAGE_SIZE, signal);
      if (page.kind === 'scanExpired') {
        signal?.throwIfAborted();
        cursor = undefined;
        continue;
      }
      for (const { snapshot } of page.items) {
        const relocation = snapshot.relocation;
        if (
          snapshot.ownerId === owner.ownerId &&
          snapshot.ownerLeaseGeneration === owner.leaseGeneration &&
          relocation !== undefined &&
          hasReachedAuthorityRelocationPhase(relocation, 'committed')
        ) {
          this.diagnostic('warn', '[zlink.runtime.relocation.unfinished]', {
            detail: { relocationId: relocation.relocationId, phase: relocation.phase }
          });
          return true;
        }
      }
      if (page.nextCursor === undefined) return false;
      cursor = page.nextCursor;
    }
  }

  requireRelocatableActor(meshName: string, actorType: string): void {
    if (this.actorRegistration(meshName, actorType).relocation.kind === 'disabled') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestRejected,
        `Relocation is disabled for Actor type '${actorType}'.`
      );
    }
  }

  async relocateActorJoin(
    input: Parameters<ZLinkActorJoinRelocation['relocateActorJoin']>[0]
  ): ReturnType<ZLinkActorJoinRelocation['relocateActorJoin']> {
    const sourceRef = input.state.nativeActorRef;
    if (sourceRef === undefined) {
      throw new Error(`Actor '${input.state.actorId}' has no source authority identity.`);
    }
    const descriptors = await this.options.liveDescriptors(input.meshName, input.signal);
    const target = descriptors.find((value) =>
      routingIdsEqual(value.rid, input.target.targetNodeRid)
    );
    if (target === undefined) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Actor '${input.state.actorId}' Join target '${String(input.target.targetNodeRid)}' is not live.`
      );
    }
    if (
      input.target.targetNodeGeneration !== undefined &&
      target.lifecycleGeneration !== input.target.targetNodeGeneration
    ) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Actor '${input.state.actorId}' Join target generation changed after admission.`
      );
    }
    const actorRegistration = this.actorRegistration(
      input.state.meshName ?? input.meshName,
      input.state.actorType ?? ''
    );
    this.reserveExactRelocationId(input.relocationId);
    let resolveReady!: (failure?: ServiceRelocationPostCommitError) => void;
    const ready = new Promise<void>((resolve, reject) => {
      resolveReady = (failure) => {
        if (failure === undefined) resolve();
        else reject(failure.cause);
      };
    });
    let acceptRelay!: () => void;
    const relayReady = new Promise<void>((resolve) => {
      acceptRelay = resolve;
    });
    const profile: SourceActorJoinProfile = {
      actor: input.actor,
      state: input.state,
      sourceActorRef: sourceRef,
      sourceSpotId: input.state.spotId,
      targetSpotId: input.target.spotId,
      targetNodeRid: input.target.targetNodeRid,
      targetNodeGeneration: target.lifecycleGeneration,
      relocationContentType:
        actorRegistration.relocation.kind === 'snapshot'
          ? SNAPSHOT_RELOCATION_CONTENT_TYPE
          : RECREATE_RELOCATION_CONTENT_TYPE,
      operationId: input.operationId,
      completionRequested: input.completionRequested,
      releaseClaim: input.releaseClaim,
      canonicalRecovery: input.canonicalRecovery,
      relayReady: acceptRelay,
      ready,
      resolveReady
    };
    this.sourceActorJoinProfiles.set(input.relocationId, profile);
    const membershipEpoch =
      input.state.spotMembershipEpoch > 0n ? input.state.spotMembershipEpoch : 1n;
    const spotGeneration = input.target.targetSpotGeneration ?? target.lifecycleGeneration;
    const cleanup = (async () => {
      try {
        await this.relocateStandaloneActor(
          input.meshName,
          input.state,
          target,
          target.applicationVersion,
          input.signal,
          {
            ...input.target,
            spotKind:
              input.target.spotKind === ZLinkSpotKind.Entry
                ? ZLinkSpotKind.Entry
                : ZLinkSpotKind.User,
            spotObjectGeneration: spotGeneration
          },
          input.relocationId,
          profile,
          input.advertisedReceiveChunkLimitBytes,
          input.deadlineAtMs
        );
        resolveReady();
      } catch (error) {
        if (error instanceof ServiceRelocationPostCommitError) {
          resolveReady(error);
          this.completeActorJoinSourceCleanup(input.state.actorId);
        } else {
          this.sourceActorJoinProfiles.delete(input.relocationId);
          resolveReady();
          if (profile.sourcePreservedNotified === true) {
            markActorJoinSourcePreserved(error);
          }
          throw error;
        }
      } finally {
        this.sourceRelocationIds.delete(input.relocationId);
      }
    })();
    const settledCleanup = Promise.allSettled([cleanup]);
    await Promise.race([relayReady, cleanup]);
    return {
      sourceCleanup: async () => {
        const [outcome] = await settledCleanup;
        if (outcome.status === 'rejected') throw outcome.reason;
      },
      actorRef: {
        actorId: sourceRef.actorId,
        generation: sourceRef.generation,
        nodeRid: target.rid
      },
      membershipEpoch,
      spotGeneration
    };
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    this.stopCommittedCleanup();
    const errors: unknown[] = [];
    try {
      await this.drainTargetAttempts().finally(() => this.discardUnclaimedTargetAdmissions());
    } catch (error) {
      errors.push(error);
    }
    this.targetPublicationStop.abort();
    this.targetStages.clear();
    this.terminalTargets.clear();
    const stoppedAssemblyError = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ShuttingDown,
      'Relocation runtime stopped.'
    );
    for (const pending of this.targetAssemblies.values()) {
      pending.assembly.fail(stoppedAssemblyError);
    }
    this.targetAssemblies.clear();
    this.targetReadyFailures.clear();
    for (const window of this.sourceCutoverWindows.values()) {
      if (window.followTimer !== undefined) window.followTimer.cancel();
    }
    const hadSourceWindows = this.sourceCutoverWindows.size !== 0;
    this.sourceCutoverWindows.clear();
    if (hadSourceWindows) this.options.sourceQuiescenceChanged?.();
    const stopped = new ServiceRelocationRuntimeStoppedError();
    this.targetPrepareOperations.clear();
    for (const pending of this.pendingReplyRelays.values()) {
      if (pending.timer !== undefined) clearTimeout(pending.timer);
      pending.reject(stopped);
    }
    this.pendingReplyRelays.clear();
    for (const pending of this.pendingSessionRelocations.values()) {
      if (pending.deadlineTimer !== undefined) pending.deadlineTimer.cancel();
      pending.reject(stopped);
    }
    this.pendingSessionRelocations.clear();
    this.waitingSessionSeals.clear();
    this.terminalSessionRelocations.clear();
    await this.drainActorJoinSources();
    await this.options.boundSessionRelocation?.clear?.();
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Relocation runtime stop failed.');
  }

  /** Actor destruction joins this incarnation's existing relocation lifecycle. */
  async drainTargetActorRelocation(actor: ZLinkActor): Promise<void> {
    for (const stage of this.targetStages.values()) {
      for (const hidden of stage.staging.hidden.values()) {
        if (hidden.actor === actor) {
          await stage.finalize;
          break;
        }
      }
    }
  }

  /** Host shutdown waits for the existing attempt terminal before releasing its lease. */
  async drainTargetAttempts(deadline = this.options.shutdownDeadline?.()): Promise<void> {
    // A verified cutover may start publication during drain or already be waiting in OnInitialize.
    const expire = (): void => this.targetPublicationStop.abort(deadline?.reason);
    if (deadline?.aborted === true) expire();
    else deadline?.addEventListener('abort', expire, { once: true });
    try {
      await this.settleTargetAttempts();
    } finally {
      deadline?.removeEventListener('abort', expire);
    }
  }

  private async settleTargetAttempts(): Promise<void> {
    const shuttingDownError = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ShuttingDown,
      'Relocation target is shutting down.'
    );
    this.targetPreparationStop.abort(shuttingDownError);
    this.stopCommittedCleanup();
    for (const pending of this.targetAssemblies.values()) {
      pending.assembly.fail(shuttingDownError);
    }
    await Promise.allSettled(
      [...this.targetPrepareOperations.values()].map((value) => value.promise)
    );
    const results = await Promise.allSettled(
      [...this.targetStages.entries()].map(([stagingId, stage]) => {
        if (stage.fallback !== undefined) stage.fallback.cancel();
        return stage.lane.finally(() => {
          if (stage.phase === 'failed') return stage.finalize;
          if (this.targetStageSealed(stage)) {
            const terminal = this.discardTargetStage(stagingId, stage);
            this.trackTargetFinalize(stage, terminal);
            return terminal;
          }
          return this.beginTargetFinalize(
            stage.offer.reservation.plan.targetDescriptor.meshName,
            stagingId,
            stage
          );
        });
      })
    );
    const stop = this.targetPublicationStop.signal;
    if (!stop.aborted) {
      await raceAbort(Promise.allSettled(this.targetAborts), stop).catch((error: unknown) => {
        if (!stop.aborted) throw error;
      });
    }
    const errors = results.flatMap((result) =>
      result.status === 'rejected' ? [result.reason as unknown] : []
    );
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Relocation target drain failed.');
  }

  /** Releases admissions that completed while the sealed host was draining. */
  discardUnclaimedTargetAdmissions(): void {
    if (this.relocationStopping()) {
      this.options.spotManager()?.formalRemoteActorAdmissions.discardUnclaimedAccepted();
    }
  }

  /** Spec 28 §4.4: the target owner alone orders shutdown seal and verified cutover. */
  private targetStageSealed(stage: LocalStage): boolean {
    return !stage.cutoverReceived && this.relocationStopping();
  }

  /** The Shutdown admission seal: closed once the target owner starts shutdown. */
  private relocationStopping(): boolean {
    return this.disposed || this.options.shutdownRequested?.().aborted === true;
  }

  completeActorJoinSourceCleanup(actorId: string): void {
    for (const [relocationId, profile] of this.sourceActorJoinProfiles) {
      if (profile.state.actorId !== actorId) continue;
      void this.retireActorJoinSource(relocationId, profile);
    }
  }

  /** Drains the exact source scopes before their Spot lifecycle owners stop. */
  async drainActorJoinSources(meshName?: string): Promise<void> {
    await Promise.all(
      [...this.sourceActorJoinProfiles].map(([relocationId, profile]) =>
        meshName === undefined || profile.state.meshName === meshName
          ? this.retireActorJoinSource(relocationId, profile)
          : undefined
      )
    );
  }

  private retireActorJoinSource(
    relocationId: string,
    profile: SourceActorJoinProfile
  ): Promise<void> {
    return (profile.retirement ??= this.finalizeActorJoinSource(profile, relocationId).finally(
      () => {
        if (this.sourceActorJoinProfiles.get(relocationId) === profile) {
          this.sourceActorJoinProfiles.delete(relocationId);
        }
      }
    ));
  }

  private async finalizeActorJoinSource(
    profile: SourceActorJoinProfile,
    relocationId: string
  ): Promise<void> {
    const lease = this.options.diagnosticLease?.();
    const failures: unknown[] = [];
    try {
      await profile.ready;
    } catch (error) {
      failures.push(error);
    }
    // A pre-commit failure removed this attempt and restored the source.
    if (this.sourceActorJoinProfiles.get(relocationId) !== profile) return;
    delete profile.sourceMembership;
    try {
      await this.options.actorTransfer.completeRelocationSourceLeave(
        profile.actor,
        profile.sourceSpotId
      );
    } catch (error) {
      failures.push(error);
    }
    try {
      await this.options
        .actorManager()
        ?.completeCoreRelocationSource(profile.state.actorId, profile.state);
    } catch (error) {
      failures.push(error);
    }
    if (failures.length > 0) {
      logDiagnostic(
        lease,
        'error',
        'relocation',
        '[zlink.runtime.relocation.source_cleanup_failed]',
        {
          error:
            failures.length === 1
              ? failures[0]
              : new AggregateError(failures, 'Actor source retirement failed.', {
                  cause: failures[0]
                }),
          detail: failures.length > 1 ? { failureCount: failures.length } : undefined
        }
      );
    }
  }

  async relocateMesh(
    meshName: string,
    targetApplicationVersion?: bigint,
    signal?: AbortSignal,
    stopStartingSignal?: AbortSignal
  ): Promise<{ readonly targetCommittedCount: number }> {
    const spotManager = this.options.spotManager();
    const actorManager = this.options.actorManager();
    // A stateless host has no relocation work. The corresponding managers are
    // not created for that registration, and the no-op path must still allow
    // the host relocation lifecycle to complete.
    if (spotManager === undefined || actorManager === undefined) {
      return { targetCommittedCount: 0 };
    }
    const sourceOwner = this.options.currentOwner();
    const tracking = spotManager as Partial<
      Pick<DefaultZLinkSpotManager, 'hasRelocationDiscard' | 'discardedAggregateMembers'>
    >;
    const checkSpotDiscards = () => {
      if (tracking.hasRelocationDiscard?.(meshName) === true) {
        throw new ServiceRelocationDiscardedObjectError(
          'Spot was discarded after execution right loss during relocation.'
        );
      }
    };
    const groupedActorIds = tracking.discardedAggregateMembers?.(meshName) ?? new Set<string>();
    const shells: Array<Pick<ServiceRelocationUnit, 'id' | 'relocate'>> = [];
    const actors: typeof shells = [];
    const aggregates: typeof shells = [];
    const skippedUnits = new Set<string>();
    const addActor = (
      state: ZLinkActorRuntimeState,
      relocate: (relocationSignal?: AbortSignal) => Promise<void>
    ): void => {
      const id = `actor:${state.actorId}`;
      actors.push({
        id,
        relocate: async (relocationSignal) => {
          if (state.isExecutionDiscarded) {
            throw this.createDiscardedActorRelocationError(state, sourceOwner);
          }
          // An Actor that was removed before this unit started has nothing to relocate.
          if (actorManager.getState(state.actorId) !== state) {
            markCurrentRelocationUnitSkipped();
            return;
          }
          await relocate(relocationSignal);
        }
      });
    };
    for (const activation of spotManager.relocationActivations(meshName)) {
      const kind = this.spotKind(meshName, activation);
      if (kind === undefined) continue;
      const states = actorManager
        .snapshotStates()
        .filter(
          (state) => state.actor !== undefined && String(state.spotId) === String(activation.spotId)
        );
      for (const state of states) groupedActorIds.add(state.actorId);
      if (
        kind === 'user_spot' &&
        activation.executionMode === ZLinkUserSpotExecutionMode.PerActor
      ) {
        const spotUnitId = `spot:${String(activation.spotId)}`;
        shells.push({
          id: spotUnitId,
          relocate: (relocationSignal) =>
            this.relocatePerActorSpotShell(
              meshName,
              activation,
              undefined,
              targetApplicationVersion,
              relocationSignal
            )
        });
        for (const state of states) {
          addActor(state, async (relocationSignal) => {
            if (state.isExecutionDiscarded) {
              throw this.createDiscardedActorRelocationError(state, sourceOwner);
            }
            if (await this.shouldSkipClosingActor(state, false, relocationSignal)) {
              markCurrentRelocationUnitSkipped();
              return;
            }
            const spotAuthority = await requireAuthority(
              this.requireLocationStore(),
              encodeAuthorityKey('user_spot', String(activation.spotId)),
              relocationSignal
            );
            await this.relocateStandaloneActor(
              meshName,
              state,
              undefined,
              targetApplicationVersion,
              relocationSignal,
              {
                ...committedSpotRoute(
                  meshName,
                  activation.spotId,
                  ZLinkSpotKind.User,
                  spotAuthority.allocation.descriptor.rid,
                  spotAuthority
                ),
                spotObjectGeneration: spotAuthority.objectGeneration
              }
            );
          });
        }
        continue;
      }
      const spotUnitId = `spot:${String(activation.spotId)}`;
      aggregates.push({
        id: spotUnitId,
        relocate: (relocationSignal) =>
          this.relocateSpotAggregate(
            meshName,
            activation,
            kind,
            states,
            undefined,
            targetApplicationVersion,
            relocationSignal
          )
      });
    }

    for (const state of actorManager.snapshotStates()) {
      if (state.actor === undefined || groupedActorIds.has(state.actorId)) continue;
      if ((state.meshName ?? meshName) !== meshName) continue;
      addActor(state, (relocationSignal) =>
        this.relocateStandaloneActor(
          meshName,
          state,
          undefined,
          targetApplicationVersion,
          relocationSignal,
          undefined,
          undefined,
          undefined,
          undefined,
          undefined,
          sourceOwner
        )
      );
    }
    if (typeof actorManager.snapshotDiscardedDuringRelocation === 'function') {
      for (const discardedState of actorManager.snapshotDiscardedDuringRelocation(meshName)) {
        if (groupedActorIds.has(discardedState.actorId)) continue;
        groupedActorIds.add(discardedState.actorId);
        addActor(discardedState, async () => {
          throw this.createDiscardedActorRelocationError(discardedState, sourceOwner);
        });
      }
    }
    const started: Array<{ readonly id: string; readonly run: Promise<void> }> = [];
    const unitCount = shells.length + actors.length + aggregates.length;
    if (unitCount === 0) {
      if (
        tracking.hasRelocationDiscard?.(meshName) === true &&
        this.isSourceOwnerLeaseLost(sourceOwner)
      ) {
        throw new ServiceRelocationAuthorityError('Source lease lost after Spot discard.');
      }
      checkSpotDiscards();
      return { targetCommittedCount: 0 };
    }
    const operationSignal = signal ?? new AbortController().signal;
    const deadlineMs =
      signal === undefined
        ? RELOCATION_OPERATION_TIMEOUT_MS
        : RELOCATION_ABORTABLE_OPERATION_TIMEOUT_MS;
    const runBatches = async (batches: ReadonlyArray<typeof shells>): Promise<void> => {
      const maintenance = new ServiceMaintenanceRuntime({
        preflight: async () => true,
        publishState: () => undefined,
        forceStop: () => undefined
      });
      for (const batch of batches) {
        maintenance.enqueueBatch(
          batch.map((unit) => ({
            id: unit.id,
            ready: () => true,
            relocate: (relocationSignal) => {
              const tracker = { skipped: false };
              const run = relocationUnitOutcome
                .run(tracker, () => unit.relocate(relocationSignal))
                .then(() => {
                  if (tracker.skipped) skippedUnits.add(unit.id);
                });
              if (isStructuralGuardEnabled()) {
                trackDiagnosticCompletion(run, `relocation ${unit.id}`);
              }
              started.push({ id: unit.id, run });
              return run;
            }
          }))
        );
      }
      const result = await raceAbort(
        maintenance.start('retire', deadlineMs, stopStartingSignal, operationSignal),
        operationSignal
      );
      if (result.state === 'completed') return;
      throw result.terminalError ?? new Error(`Host relocation ended in '${result.state}'.`);
    };
    let failure: unknown;
    try {
      await runBatches([shells, actors, aggregates]);
      checkSpotDiscards();
      return {
        targetCommittedCount: started.filter((entry) => !skippedUnits.has(entry.id)).length
      };
    } catch (error) {
      failure = error;
    }
    // The host result follows the settled authority of every started unit
    // (spec 30 §13): a unit completes only after its target commit is
    // confirmed, so a failure beside a completed unit leaves units on both
    // sides. Objects skipped while closing never moved to the target.
    const settled = await Promise.allSettled(started.map((entry) => entry.run));
    const targetSide = settled.filter(
      (value, index) =>
        !skippedUnits.has(started[index]!.id) &&
        (value.status === 'fulfilled' || value.reason instanceof ServiceRelocationPostCommitError)
    ).length;
    const authorityError = settled.find(
      (value): value is PromiseRejectedResult =>
        value.status === 'rejected' && value.reason instanceof ServiceRelocationAuthorityError
    );
    if (authorityError !== undefined) throw authorityError.reason;
    const discardedError = settled.find(
      (value): value is PromiseRejectedResult =>
        value.status === 'rejected' && value.reason instanceof ServiceRelocationDiscardedObjectError
    );
    if (
      tracking.hasRelocationDiscard?.(meshName) === true &&
      (targetSide > 0 || this.isSourceOwnerLeaseLost(sourceOwner))
    ) {
      throw new ServiceRelocationAuthorityError(
        'Spot was discarded after execution right loss during relocation.',
        { cause: failure }
      );
    }
    if (discardedError !== undefined && this.isSourceOwnerLeaseLost(sourceOwner)) {
      throw new ServiceRelocationAuthorityError(discardedError.reason.message, {
        cause: discardedError.reason
      });
    }
    // A unit that never started also stays on the source.
    if (targetSide > 0 && targetSide < unitCount - skippedUnits.size) {
      throw new ServiceRelocationAuthorityError(
        'Relocation units settled on both the source and the target.',
        { cause: failure }
      );
    }
    if (targetSide > 0 && stopStartingSignal?.aborted === true) {
      // Preserve target-side commit evidence if stop-starting raced the final unit.
      const shutdownSignal = this.options.shutdownSignal?.();
      const shutdownRequested = this.options.shutdownRequested?.();
      if (shutdownSignal?.aborted !== true && shutdownRequested?.aborted !== true) {
        throw new ServiceRelocationAuthorityError(
          'Relocation units settled on both the source and the target.',
          { cause: failure }
        );
      }
    }
    throw failure;
  }

  tryHandleControl(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal
  ): boolean | Promise<boolean> {
    const ingress = record.serviceIngress;
    if (ingress === undefined) return false;
    const { wire } = ingress;
    const command = wire.command;
    if (command === actorRetireCommand) {
      if (
        record.domain !== ReadyDomain.Infrastructure ||
        record.kind !== ReceiveKind.NodeSend ||
        record.sourceNodeRid === null ||
        record.sourceNodeGeneration === undefined ||
        record.sourceNodeGeneration === 0n
      )
        return false;
      return this.acceptActorJoinSourceLeave(
        meshName,
        record.sourceNodeRid,
        record.sourceNodeGeneration,
        wire[actorRetireCommand] as ActorLeftRecord
      );
    }
    const handled = this.handleControl(meshName, record, wire, ingress.parts, signal);
    if (!completesAfterReceive(command)) return handled;
    return handled.catch((error: unknown) => {
      this.diagnostic(
        'warn',
        command === replyRelayCommand
          ? '[zlink.runtime.relocation.reply_relay_failed]'
          : '[zlink.runtime.relocation.session_seal_failed]',
        {
          detail: { command },
          error
        }
      );
      throw error;
    });
  }

  private async handleControl(
    meshName: string,
    record: ReceiveRecord,
    wire: ServiceWireValue,
    [, payload]: readonly Uint8Array[],
    signal?: AbortSignal
  ): Promise<boolean> {
    const command = wire.command;
    if (command === replyRelayCommand) {
      const reservation = takeReplyRelayReservation(record);
      let relay: ServiceMaintenanceReplyRelay;
      let accepted: {
        readonly terminal: Promise<ServiceMaintenanceReplyRelayAck['status']>;
        readonly requestSource: ServiceMaintenanceReplyRelayAck['requestSource'];
      };
      try {
        relay = projectMaintenanceReplyRelay(wire, payload);
        accepted = await this.handleReplyRelay(meshName, relay, record.sourceNodeRid, signal);
      } catch (error) {
        reservation?.release();
        throw error;
      }
      void accepted.terminal
        .then((status) =>
          this.sendReplyRelayAck(
            meshName,
            relay,
            record.sourceNodeRid,
            status,
            accepted.requestSource
          )
        )
        .catch((error: unknown) =>
          this.diagnostic('warn', '[zlink.runtime.relocation.reply_relay_failed]', {
            detail: { operation: relay.operation },
            error
          })
        )
        .finally(() => reservation?.release());
      return true;
    }
    if (command === 'sessionRelocationSealed') {
      this.acceptSessionRelocationResponse(
        projectSessionRelocationSealed(wire),
        record.sourceNodeRid
      );
      return true;
    }
    if (command === sessionRelocationSealCommand) {
      const request = projectSessionRelocationSeal(wire);
      const key = serviceSessionRelocationIdentityKey(request);
      const source = record.sourceNodeRid;
      const resume = () => {
        if (this.waitingSessionSeals.get(key) !== request) return;
        this.waitingSessionSeals.delete(key);
        if (signal?.aborted === true) return;
        void this.runSessionRelocationSeal(meshName, request, source, signal).catch(
          (error: unknown) =>
            this.diagnostic('warn', '[zlink.runtime.relocation.session_seal_failed]', {
              detail: { key },
              error
            })
        );
      };
      try {
        this.validateSealSender(meshName, request, source);
      } catch (error) {
        traceSessionBindingControlDrop(
          this.options.messageFlow?.(),
          source ?? '',
          request.actor.actor.actorId,
          sessionRelocationSealCommand,
          error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
            ? 'location_unavailable'
            : 'stale_target',
          error
        );
        throw error;
      }
      if (this.requireMeshNode(meshName).deferBindingSeal?.(request, resume) === true) {
        this.waitingSessionSeals.set(key, request);
        return true;
      }
      await this.runSessionRelocationSeal(meshName, request, source, signal);
      return true;
    }
    if (command === 'sessionRelocationRoute') {
      const request = projectSessionRelocationRoute(wire);
      await this.handleSessionRelocationRoute(meshName, request, record.sourceNodeRid, signal);
      return true;
    }
    if (command === 'replyRelayAck') {
      this.acceptReplyRelayAck(projectMaintenanceReplyRelayAck(wire), record);
      return true;
    }
    let request = projectMaintenanceRelocationControl(wire, payload);
    if (request === undefined) return false;
    // Ready(30) and Failed(53) are replies to Prepare(40), never independent
    // inbound controls. The source consumes them on Core's request reply leg.
    if (request.kind === 'ready' || request.kind === 'failed') return false;
    if (request.kind === 'state') {
      this.acceptRelocationStateChunk(request, record.sourceNodeRid);
      return true;
    }
    if (request.kind === 'prepare') {
      const receivedAtMs = performance.now();
      if (record.sourceNodeRid === null) {
        throw new Error('Relocation prepare has no authenticated source node.');
      }
      if (record.kind !== ReceiveKind.NodeRequest) {
        throw new ServiceWireProtocolError('Relocation prepare requires a Core request leg.');
      }
      const operationKey = relocationStagingId(request);
      const fingerprint = stringifyWire(request);
      const readyFailure = this.targetReadyFailures.get(operationKey);
      const stage = this.targetStages.get(operationKey);
      const terminal = this.terminalTargets.get(operationKey);
      let operation = this.targetPrepareOperations.get(operationKey);
      const acceptedFingerprint =
        readyFailure?.fingerprint ??
        operation?.fingerprint ??
        this.targetAssemblies.get(operationKey)?.fingerprint ??
        stage?.offer.prepareFingerprint ??
        terminal?.fingerprint;
      if (!routingIdsEqual(request.sourceNodeRid, record.sourceNodeRid)) return true;
      if (acceptedFingerprint !== undefined && acceptedFingerprint !== fingerprint) {
        if (!samePrepareIdentity(acceptedFingerprint, request)) return true;
        this.replyPrepare(
          record,
          relocationFailed(request, ServiceWireFrameworkErrorCode.relocationDataLost)
        );
        return true;
      }
      // A restore that failed outright is terminal: the source observes the
      // same explicit relocationFailed on every identical Prepare resend
      // rather than a silent stall.
      if (readyFailure !== undefined) {
        this.replyPrepare(record, readyFailure.response);
        return true;
      }
      // A repeated command 40 owns a reply leg, never a second assembly (§4.3).
      if (stage !== undefined || terminal !== undefined) {
        if (terminal !== undefined) this.terminalTargets.touch(operationKey);
        const discarded = stage?.phase === 'failed' || terminal?.discarded === true;
        this.replyPrepare(
          record,
          discarded
            ? relocationFailed(
                request,
                frameworkRelocationFailureCode(ZLinkFrameworkErrorKind.Unavailable)
              )
            : relocationReady(request)
        );
        return true;
      }
      if (operation === undefined) {
        // The prepare turn must not block the ordered dispatch lane: the
        // payload chunks that complete this operation arrive as later records
        // on the same connection. Register the assembly synchronously, then
        // finish the restore and the Ready reply asynchronously.
        let promise: Promise<ServiceMaintenanceRelocationReady>;
        try {
          this.registerTargetAssembly(operationKey, request, record.sourceNodeRid);
          promise = this.handlePrepareControl(
            meshName,
            operationKey,
            request,
            record.sourceNodeRid,
            signal,
            receivedAtMs
          );
        } catch (error) {
          promise = Promise.reject(error);
        }
        operation = { fingerprint, promise };
        this.targetPrepareOperations.set(operationKey, operation);
        void promise
          .finally(() => {
            if (this.targetPrepareOperations.get(operationKey) === operation) {
              this.targetPrepareOperations.delete(operationKey);
            }
          })
          .catch(() => undefined);
      }
      void this.deliverTargetReady(meshName, operationKey, request, record, operation.promise);
      return true;
    }
    await this.handleOneWayControl(meshName, request, record.sourceNodeRid, signal);
    return true;
  }

  /** Sends the Ready reply once the async restore finished; failures replay on resend. */
  async deliverTargetReady(
    meshName: string,
    operationKey: string,
    request: ServiceMaintenanceRelocationPrepare,
    ingress: ReceiveRecord,
    operation: Promise<ServiceMaintenanceRelocationReady>
  ): Promise<void> {
    let response: ServiceMaintenanceRelocationReady;
    try {
      response = await operation;
    } catch (error) {
      // The restore itself failed (chunk assembly/checksum, factory,
      // restore or staging): this is terminal. Send relocationFailed
      // (command 53) once and remember it so an identical Prepare resend
      // replays the same response instead of retrying the restore.
      const failed = relocationFailed(request, relocationFailedFailureCode(error));
      this.targetReadyFailures.set(operationKey, {
        fingerprint: stringifyWire(request),
        response: failed
      });
      // The stored failure replay is bounded by the same Restore validity
      // window as everything else in this attempt — it is not kept forever
      // (spec 28 §9).
      const failureExpiry = setTimeout(() => {
        this.targetReadyFailures.delete(operationKey);
      }, RELOCATION_OPERATION_RETENTION_MS);
      failureExpiry.unref();
      this.diagnostic('error', '[zlink.runtime.relocation.restore_failed]', {
        detail: { operationKey },
        error
      });
      const submitted = this.replyPrepare(ingress, failed);
      if (submitted !== SubmitResult.Ok) {
        this.diagnostic('error', '[zlink.runtime.relocation.failure_reply_failed]', {
          detail: { operationKey },
          error
        });
      }
      return;
    }
    // The prepared stage waits for cutover or authority settlement even if
    // the reply never reaches the source (Relocation flow §4.4).
    this.armTargetCutoverFallback(meshName, operationKey);
    if (this.replyPrepare(ingress, response) !== SubmitResult.Ok) {
      this.diagnostic('warn', '[zlink.runtime.relocation.ready_submit_failed]', {
        detail: { operationKey }
      });
    }
  }

  private replyPrepare(
    ingress: ReceiveRecord,
    response: ServiceMaintenanceRelocationReady | ServiceMaintenanceRelocationFailed
  ): SubmitResult {
    try {
      return ingress.reply(encodeServiceRelocationControlResponse(response));
    } catch {
      return SubmitResult.NotConnected;
    }
  }

  /** Copies one exact-identity payload chunk into its registered assembly. */
  private acceptRelocationStateChunk(
    request: ServiceMaintenanceRelocationState,
    sourceNodeRid: RoutingId | null
  ): void {
    const operationKey = relocationStagingId(request);
    const pending = this.targetAssemblies.get(operationKey);
    if (
      pending === undefined ||
      sourceNodeRid === null ||
      !routingIdsEqual(sourceNodeRid, pending.authenticatedSourceNodeRid) ||
      request.senderRole !== 'source' ||
      !sameCoordinator(request.coordinator, pending.prepare.coordinator) ||
      !sameRelocationObject(request.object, pending.prepare.object)
    ) {
      // Spec 28 §4.3 — a chunk with a different exact identity is never
      // attached to an in-progress assembly; it is discarded.
      this.diagnostic('warn', '[zlink.runtime.relocation.stale_state_chunk]', {
        detail: { operationKey }
      });
      return;
    }
    let chunkData = request.chunkData;
    if (this.relocationIntegrityFaultGate()?.consumeChecksumMismatch() === true) {
      // Preserve the exact command identity and manifest while changing only
      // one delivered payload byte.
      chunkData = Buffer.from(chunkData);
      if (chunkData.byteLength > 0) chunkData[0] ^= 0x01;
    }
    pending.assembly.accept(request.chunkOrdinal, chunkData);
  }

  private registerTargetAssembly(
    operationKey: string,
    request: ServiceMaintenanceRelocationPrepare,
    authenticatedSourceNodeRid: string
  ): TargetPayloadAssembly {
    const existing = this.targetAssemblies.get(operationKey);
    if (existing !== undefined) {
      return existing;
    }
    const pending: TargetPayloadAssembly = {
      prepare: request,
      fingerprint: stringifyWire(request),
      authenticatedSourceNodeRid,
      assembly: new ZLinkRelocationPayloadAssembly(
        Number(request.payloadTotalLength),
        request.payloadChunkCount,
        request.payloadChecksumCrc32c,
        createServiceRelocationStreamDecoder(
          Number(request.payloadTotalLength),
          request.payloadChecksumCrc32c,
          1n,
          request.object.kind
        )
      )
    };
    this.targetAssemblies.set(operationKey, pending);
    if (this.relocationIntegrityFaultGate()?.consumeIdentityConflict() === true) {
      throw new ServiceRelocationDataLostError(
        pending.assembly.fail(
          `Relocation '${operationKey}' repeated Prepare with a conflicting manifest.`
        ).message
      );
    }
    return pending;
  }

  private relocationIntegrityFaultGate(): ZLinkInternalRelocationIntegrityFaultGate | undefined {
    try {
      return this.options.providerResolver?.get?.(
        ZLINK_INTERNAL_RELOCATION_INTEGRITY_FAULT_GATE as unknown as Type<ZLinkInternalRelocationIntegrityFaultGate>
      );
    } catch {
      return undefined;
    }
  }

  requestSessionRelocationSeal(
    meshName: string,
    targetNodeRid: RoutingId,
    request: ServiceSessionRelocationSeal,
    signal?: AbortSignal
  ): Promise<ServiceSessionRelocationSealed> {
    return this.requestSessionRelocationSealControl(meshName, targetNodeRid, request, signal);
  }

  async sendSessionRelocationRoute(
    meshName: string,
    targetNodeRid: RoutingId,
    request: ServiceSessionRelocationRoute,
    signal?: AbortSignal
  ): Promise<void> {
    //  A relocation whose session owner IS this node publishes the route
    //  to itself; RouteMesh has no self connection (NotConnected), so the
    //  control dispatches through the same inbound handler locally.
    const localRid = this.requireMeshNode(meshName).status().routingId;
    if (routingIdsEqual(localRid, targetNodeRid)) {
      await this.handleSessionRelocationRoute(meshName, request, localRid, signal);
      return;
    }
    //  Spec 20 §5.1 / config-10 ST-E1C: command 44 is a one-way control with
    //  no response or application ACK. Submit exactly once; a rejected
    //  submit is warned once without turning the committed relocation into a
    //  retry loop. The receiving Session owns seal-timeout cleanup, after
    //  which reconnect plus explicit bind is the only recovery path -- never
    //  a second command 44 send.
    const bytes = encodeSessionRelocationRoute(request);
    signal?.throwIfAborted();
    const submitted = await this.sendInfrastructureControl(meshName, targetNodeRid, bytes);
    if (submitted !== SubmitResult.Ok) {
      this.diagnostic('warn', '[zlink.runtime.relocation.session_route_submit_failed]', {
        detail: { actorId: request.actor.actorId, submitted }
      });
    }
  }

  async confirmSessionOrder(
    target: ZLinkRemoteBoundSessionTarget | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    const request = target?.serviceWireRelocation?.seal;
    if (target === undefined || request === undefined) return;
    if (this.requireMeshNode(target.routerChannelId).sessionOrder === undefined) return;
    // The second 42 has the same identity but needs a fresh acknowledgment.
    this.terminalSessionRelocations.delete(sessionRelocationPendingKey(request));
    await this.requestSessionRelocationSeal(
      target.routerChannelId,
      target.targetNodeRid,
      request,
      signal
    );
  }

  private requestSessionRelocationSealControl(
    meshName: string,
    targetNodeRid: RoutingId,
    request: ServiceSessionRelocationSeal,
    signal?: AbortSignal
  ): Promise<ServiceSessionRelocationSealed> {
    const key = sessionRelocationPendingKey(request);
    const bytes = encodeSessionRelocationSeal(request);
    const requestFingerprint = bytes.toString('base64');
    const expectedTarget = encodeRoutingIdStorageHex(targetNodeRid);
    const terminal = this.terminalSessionRelocations.get(key);
    if (terminal !== undefined) {
      if (
        terminal.targetNodeRid !== expectedTarget ||
        terminal.requestFingerprint !== requestFingerprint
      ) {
        return Promise.reject(
          new ServiceWireProtocolError(
            `Session relocation control '${key}' repeated with different bytes or target.`
          )
        );
      }
      this.terminalSessionRelocations.touch(key);
      return Promise.resolve(terminal.response);
    }
    const existing = this.pendingSessionRelocations.get(key);
    if (existing !== undefined) {
      if (
        existing.targetNodeRid !== expectedTarget ||
        existing.requestFingerprint !== requestFingerprint
      ) {
        return Promise.reject(
          new ServiceWireProtocolError(
            `Session relocation control '${key}' repeated with different bytes or target.`
          )
        );
      }
      return existing.promise;
    }

    let resolvePromise!: (response: ServiceSessionRelocationSealed) => void;
    let rejectPromise!: (error: unknown) => void;
    const promise = new Promise<ServiceSessionRelocationSealed>((resolve, reject) => {
      resolvePromise = resolve;
      rejectPromise = reject;
    });
    let abortListener: (() => void) | undefined;
    let releaseRoute: (() => void) | undefined;
    let settled = false;
    const finish = (action: () => void) => {
      if (settled) return;
      settled = true;
      releaseRoute?.();
      const current = this.pendingSessionRelocations.get(key);
      if (current === pending) {
        if (current.deadlineTimer !== undefined) current.deadlineTimer.cancel();
        this.pendingSessionRelocations.delete(key);
      }
      if (abortListener !== undefined) {
        signal?.removeEventListener('abort', abortListener);
      }
      action();
    };
    let pending!: PendingSessionRelocation;
    const registration = Object.hasOwn(this.options, 'registration')
      ? this.options.registration
      : undefined;
    const locations =
      registration === undefined
        ? undefined
        : (Object.getOwnPropertyDescriptor(registration, 'locations')?.value as
            typeof registration.locations | undefined);
    const sealTimeoutMs =
      locations?.options.sessionRelocationSealTimeoutMs ??
      zlinkRuntimeDefaultLocationOptions.sessionRelocationSealTimeoutMs;
    const mesh = this.requireMeshNode(meshName);
    const localRid = mesh.status().routingId;
    const local = encodeRoutingIdStorageHex(localRid) === expectedTarget;
    const send = async (): Promise<void> => {
      if (settled) return;
      //  A seal whose session owner IS this node has no RouteMesh self
      //  connection (NotConnected); dispatch through the inbound handler
      //  locally instead of the wire.
      if (local) {
        try {
          const response = await this.handleSessionRelocationSeal(
            meshName,
            request,
            localRid,
            signal
          );
          if (response !== undefined) pending.resolve(response);
        } catch (error) {
          pending.reject(error);
        }
        return;
      }
      try {
        const submitted = await this.sendInfrastructureControl(meshName, targetNodeRid, bytes);
        if (submitted === SubmitResult.Ok) {
          pending.submitted = true;
        } else {
          pending.reject(
            createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RelocationTargetUnavailable,
              `Session relocation seal '${key}' was not accepted by RouteMesh.`,
              true
            )
          );
        }
      } catch (error) {
        pending.reject(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RelocationTargetUnavailable,
            `Session relocation seal '${key}' could not reach its RouteMesh owner.`,
            true,
            error
          )
        );
      }
    };
    pending = {
      targetNodeRid: expectedTarget,
      submitted: false,
      request,
      requestFingerprint,
      promise,
      resolve: (response) =>
        finish(() => {
          this.terminalSessionRelocations.remember(key, {
            targetNodeRid: expectedTarget,
            requestFingerprint,
            response
          });
          resolvePromise(response);
        }),
      reject: (error) => finish(() => rejectPromise(error))
    };
    this.pendingSessionRelocations.set(key, pending);
    pending.deadlineTimer = scheduleDeadline(
      () =>
        pending.reject(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
            `Session relocation seal '${key}' was not acknowledged within the relocation seal timeout.`,
            true
          )
        ),
      sealTimeoutMs
    );
    pending.deadlineTimer.unref();
    abortListener = () =>
      pending.reject(
        signal?.reason ??
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
            `Session relocation seal '${key}' was cancelled.`,
            true
          )
      );
    if (signal?.aborted === true) {
      abortListener();
      return promise;
    }
    signal?.addEventListener('abort', abortListener, { once: true });
    const order = local ? undefined : mesh.sessionOrder;
    if (order === undefined) {
      void send().catch(pending.reject);
    } else {
      releaseRoute = order.watchRoute(request.session.sessionOwnerNodeRid, () =>
        pending.reject(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RelocationTargetUnavailable,
            `Session route ended before seal '${key}' was acknowledged.`,
            true
          )
        )
      );
      void order.submit(request.session, send).catch(pending.reject);
    }
    return promise;
  }

  acceptSessionRelocationResponse(
    response: ServiceSessionRelocationSealed,
    sourceNodeRid: RoutingId | null
  ): void {
    const key = sessionRelocationResponseKey(response);
    const pending = this.pendingSessionRelocations.get(key);
    if (pending === undefined) {
      const terminal = this.terminalSessionRelocations.get(key);
      if (terminal === undefined) return;
      // Only an outstanding 42 can consume a 43. A cached first result is not a barrier.
      this.terminalSessionRelocations.touch(key);
      return;
    }
    if (!pending.submitted) return;
    if (
      sourceNodeRid === null ||
      encodeRoutingIdStorageHex(sourceNodeRid) !== pending.targetNodeRid
    ) {
      pending.reject(
        new ServiceWireProtocolError(`Session relocation ACK '${key}' source node changed.`)
      );
      return;
    }
    try {
      validateSessionRelocationResponse(pending.request, response);
      pending.resolve(response);
    } catch (error) {
      pending.reject(error);
    }
  }

  //  A relocation control dispatched locally names THIS node as its
  //  source; the peers() view never contains the local node, so its
  //  lifecycle generation comes from the node status instead.
  private sourceLifecycleGeneration(
    meshName: string,
    sourceNodeRid: RoutingId | null
  ): bigint | undefined {
    if (sourceNodeRid === null) return undefined;
    const node = this.requireMeshNode(meshName);
    const status = node.status();
    if (routingIdsEqual(status.routingId, sourceNodeRid)) {
      return status.lifecycleGeneration;
    }
    return node
      .peers()
      .find((peer) => peer.routingId !== null && routingIdsEqual(peer.routingId, sourceNodeRid))
      ?.lifecycleGeneration;
  }

  private runSessionRelocationSeal(
    meshName: string,
    request: ServiceSessionRelocationSeal,
    sourceNodeRid: RoutingId | null,
    signal?: AbortSignal
  ): Promise<void> {
    const barrier = this.requireMeshNode(meshName).waitForSessionBindingEgress?.(request);
    return (barrier ?? Promise.resolve()).then(() =>
      this.answerSessionSeal(meshName, request, sourceNodeRid, signal)
    );
  }

  private async answerSessionSeal(
    meshName: string,
    request: ServiceSessionRelocationSeal,
    source: RoutingId | null,
    signal?: AbortSignal
  ): Promise<void> {
    try {
      const response = await this.handleSessionRelocationSeal(meshName, request, source, signal);
      if (response !== undefined && source !== null) {
        await this.sendSessionRelocationResponse(
          meshName,
          source,
          encodeSessionRelocationSealed(response)
        );
      }
    } catch (error) {
      traceSessionBindingControlDrop(
        this.options.messageFlow?.(),
        source ?? '',
        request.actor.actor.actorId,
        sessionRelocationSealCommand,
        error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
          ? 'location_unavailable'
          : 'stale_target',
        error
      );
      throw error;
    }
  }

  private validateSealSender(
    meshName: string,
    request: ServiceSessionRelocationSeal,
    sourceNodeRid: RoutingId | null
  ): void {
    if (
      sourceNodeRid === null ||
      !routingIdsEqual(sourceNodeRid, request.coordinator.nodeRid) ||
      !routingIdsEqual(sourceNodeRid, request.actor.actor.nodeRid)
    ) {
      throw new ServiceWireProtocolError('Session relocation seal source has a mismatched fence.');
    }
    this.validateSessionOwnerFence(meshName, request.session);
    const generation = this.sourceLifecycleGeneration(meshName, sourceNodeRid);
    if (
      generation !== request.actor.targetNodeGeneration ||
      generation !== request.coordinator.nodeGeneration
    ) {
      throw new ServiceWireProtocolError('Session relocation seal source generation is stale.');
    }
  }

  private async handleSessionRelocationSeal(
    meshName: string,
    request: ServiceSessionRelocationSeal,
    sourceNodeRid: RoutingId | null,
    signal?: AbortSignal
  ): Promise<ServiceSessionRelocationSealed | undefined> {
    this.validateSealSender(meshName, request, sourceNodeRid);
    const handler = this.options.boundSessionRelocation?.receiveSeal;
    if (handler === undefined) {
      throw new Error('Session relocation seal ingress is not configured.');
    }
    return await handler(request, signal, () => {
      const node = this.requireMeshNode(meshName);
      if (
        routingIdsEqual(node.status().routingId, request.targetNodeRid) ||
        node.isPeerRouteReady?.(request.targetNodeRid, request.targetNodeGeneration) === true
      )
        return;
      void this.options.requestPeerReconcile?.(meshName, request.targetNodeRid).catch((error) =>
        this.diagnostic('error', '[zlink.runtime.relocation.session_route_reconcile_failed]', {
          error
        })
      );
    });
  }

  private async handleSessionRelocationRoute(
    meshName: string,
    request: ServiceSessionRelocationRoute,
    sourceNodeRid: RoutingId | null,
    _signal?: AbortSignal
  ): Promise<void> {
    this.validateSessionOwnerFence(meshName, request.session);
    const expectedSource =
      request.route.action === 'commit' ? request.route.targetNodeRid : request.coordinator.nodeRid;
    if (sourceNodeRid === null || !routingIdsEqual(sourceNodeRid, expectedSource)) {
      throw new ServiceWireProtocolError(
        'Session relocation route source does not match its action fence.'
      );
    }
    const routeSourceGeneration = this.sourceLifecycleGeneration(meshName, sourceNodeRid);
    const expectedSourceGeneration =
      request.route.action === 'commit'
        ? request.route.targetNodeGeneration
        : request.coordinator.nodeGeneration;
    if (routeSourceGeneration !== expectedSourceGeneration) {
      throw new ServiceWireProtocolError(
        'Session relocation route source lifecycle generation is stale.'
      );
    }
    const handler = this.options.boundSessionRelocation?.receiveRoute;
    if (handler === undefined) {
      throw new Error('Session relocation route ingress is not configured.');
    }
    if (
      request.route.action === 'abort' &&
      this.waitingSessionSeals.delete(serviceSessionRelocationIdentityKey(request))
    ) {
      return;
    }
    await handler(request);
  }

  private validateSessionOwnerFence(
    meshName: string,
    session: import('../foundation/service-stateful-wire-codec').ServiceSessionRelocationOwnerFence
  ): void {
    const status = this.requireMeshNode(meshName).status();
    const owner = this.options.currentOwner();
    // Session-Actor binding §4: without this host's own descriptor the command is Unavailable.
    if (owner === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        'Session owner has no live MeshNode descriptor.'
      );
    }
    const local = {
      nodeRid: status.routingId,
      nodeGeneration: status.lifecycleGeneration,
      ownerId: owner.ownerId,
      leaseGeneration: owner.leaseGeneration,
      previousLeaseGeneration: this.options.previousOwnerLeaseGeneration?.()
    };
    if (!sessionOwnerFenceMatches(local, session)) {
      throw new ServiceWireProtocolError(
        'Session relocation command does not match the local Session owner fence.'
      );
    }
  }

  private async sendSessionRelocationResponse(
    meshName: string,
    targetNodeRid: RoutingId | null,
    bytes: Uint8Array
  ): Promise<void> {
    if (targetNodeRid === null) {
      throw new ServiceWireProtocolError('Session relocation command has no authenticated source.');
    }
    const submitted = await this.sendInfrastructureControl(meshName, targetNodeRid, bytes);
    if (submitted !== SubmitResult.Ok) {
      throw new Error('Session relocation ACK was not accepted by RouteMesh.');
    }
  }

  async relocateSpotAggregate(
    meshName: string,
    activation: ZLinkSpotActivation,
    kind: 'user_spot' | 'instance_spot',
    actorStates: readonly ZLinkActorRuntimeState[],
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    if (
      (await this.relocateSpotAggregateUnit(
        meshName,
        activation,
        kind,
        actorStates,
        target,
        targetApplicationVersion,
        signal
      )) === 'skipped'
    ) {
      markCurrentRelocationUnitSkipped();
    }
  }

  private async relocateSpotAggregateUnit(
    meshName: string,
    activation: ZLinkSpotActivation,
    kind: 'user_spot' | 'instance_spot',
    actorStates: readonly ZLinkActorRuntimeState[],
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal
  ): Promise<'relocated' | 'skipped'> {
    if ((await this.ensureSpotActivationRelocatable(meshName, activation, signal)) === 'skipped') {
      return 'skipped';
    }
    const entry = { enteredCore: false };
    try {
      return await activation.serial.executeControlLifecycleOperation(() => {
        entry.enteredCore = true;
        return this.relocateSpotAggregateCore(
          meshName,
          activation,
          kind,
          actorStates,
          target,
          targetApplicationVersion,
          signal
        );
      });
    } catch (error) {
      if (!entry.enteredCore && this.isCapturedSpotClosingOrClosed(meshName, activation)) {
        return 'skipped';
      }
      throw error;
    }
  }

  private async relocateSpotAggregateCore(
    meshName: string,
    activation: ZLinkSpotActivation,
    kind: 'user_spot' | 'instance_spot',
    actorStates: readonly ZLinkActorRuntimeState[],
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal
  ): Promise<'relocated' | 'skipped'> {
    if ((await this.ensureSpotActivationRelocatable(meshName, activation, signal)) === 'skipped') {
      return 'skipped';
    }
    const store = this.requireLocationStore();
    const spotKey = encodeAuthorityKey(kind, String(activation.spotId));
    const readSpotAuthority = await store.readAuthority(spotKey, signal);
    if (readSpotAuthority.kind !== 'snapshot') {
      if (this.isCapturedSpotClosingOrClosed(meshName, activation)) {
        return 'skipped';
      }
      throw new Error(`Authority '${spotKey.value}' is missing.`);
    }
    const spotAuthority = readSpotAuthority;
    if (this.isLocalClosingAuthority(spotAuthority, meshName, activation, kind)) {
      return 'skipped';
    }
    // The supplied roster establishes membership. A live Spot link can invalidate it.
    const isMember = (state: ZLinkActorRuntimeState) => {
      if (this.isActorClosingOrGone(state)) return false;
      if (!('spotId' in state)) return true;
      const spotId = state.spotId;
      return spotId !== undefined && String(spotId) === String(activation.spotId);
    };
    const actorAuthorities = new Map<string, ZLinkAuthoritySnapshot>();
    for (const state of actorStates) {
      if (await this.shouldSkipClosingActor(state, false, signal)) continue;
      if (!isMember(state)) continue;
      const key = encodeAuthorityKey('actor', state.actorId);
      const read = await store.readAuthority(key, signal);
      if ((await this.shouldSkipClosingActor(state, false, signal)) || !isMember(state)) continue;
      if (read.kind !== 'snapshot') throw new MissingRelocationAuthorityError(key.value);
      if (this.isLocalClosingAuthority(read, meshName, state, 'actor')) {
        throw new Error(`Actor '${state.actorId}' has Closing authority.`);
      }
      actorAuthorities.set(state.actorId, read);
    }
    let liveActorStates: ZLinkActorRuntimeState[];
    let destination: ZLinkMeshNodeDescriptor;
    const sessions: SourceActorSession[] = [];
    let spotCapture: Awaited<ReturnType<ZLinkSpotActivation['captureRelocation']>> | undefined;
    let spotMessageFollowSeal: ServiceSpotMessageFollowSeal | undefined;
    let readinessBoundaryConsumed = false;
    let interruptionStartedAt: number | undefined;
    const spotRegistration = this.spotRegistration(
      meshName,
      kind,
      spotAuthority.allocation.stableType
    );
    const selectDestination = (requiredRid?: RoutingId) =>
      target ??
      this.selectTarget(
        meshName,
        this.requireMeshNode(meshName).status().routingId,
        targetApplicationVersion,
        relocationTargetRequirements([
          {
            objectKind: kind,
            stableType: spotAuthority.allocation.stableType,
            policy: spotRegistration.relocation.kind,
            count: 1
          },
          ...liveActorStates.map((state) => {
            const actorAuthority = actorAuthorities.get(state.actorId)!;
            return {
              objectKind: 'actor' as const,
              stableType: actorAuthority.allocation.stableType,
              policy: this.actorRegistration(
                state.meshName ?? meshName,
                actorAuthority.allocation.stableType
              ).relocation.kind,
              count: 1
            };
          })
        ]),
        signal,
        requiredRid
      );
    const aggregateId = this.reserveRelocationId();
    const sessionOwnership = { handedToCapture: false };
    const spotUnit: ServiceRelocationCaptureUnit = {
      authorityKey: spotKey.value,
      objectKind: kind,
      stableType: spotAuthority.allocation.stableType,
      objectGeneration: spotAuthority.objectGeneration,
      authorityOwnerGeneration: spotAuthority.authorityOwnerGeneration,
      seal: async (captureSignal) => {
        sessionOwnership.handedToCapture = true;
        const { spotCaptureOperation } = await this.afterSpotCloseDecision(
          meshName,
          activation.spotId,
          () => {
            interruptionStartedAt = performance.now();
            spotMessageFollowSeal = this.sealSpotMessageFollow(meshName, spotAuthority, activation);
            // Both Spot seals run in the same event-loop turn after the Close decision.
            return { spotCaptureOperation: activation.captureRelocation(captureSignal) };
          },
          captureSignal
        );
        spotCapture = await spotCaptureOperation;
        return {
          boundSessionState: Buffer.alloc(0),
          queuedMessages: await this.captureSpotIngress(meshName, spotMessageFollowSeal),
          timers: spotCapture!.timers.map(toServiceTimer)
        };
      },
      captureApplicationState: (captureSignal) =>
        this.captureApplication(spotRegistration.relocation, activation.spot, captureSignal),
      commitSeal: async (followAuthorities) => {
        const failures: unknown[] = [];
        try {
          await this.retireSpotSeal(
            meshName,
            activation,
            spotCapture,
            spotMessageFollowSeal,
            followAuthorities.get(spotKey.value)
          );
        } catch (error) {
          failures.push(error);
        }
        for (const session of sessions) {
          try {
            const committedAuthority = followAuthorities.get(
              encodeAuthorityKey('actor', session.state.actorId).value
            );
            const committedSpot = followAuthorities.get(spotKey.value);
            const targetActorRef = {
              actorId: session.state.actorId,
              objectGeneration: actorAuthorities.get(session.state.actorId)!.objectGeneration,
              meshName,
              nodeRid: destination.rid
            };
            await session.prepared.commit(
              committedSpotRoute(
                meshName,
                activation.spotId,
                kind === 'user_spot' ? ZLinkSpotKind.User : ZLinkSpotKind.Instance,
                destination.rid,
                committedSpot
              ),
              targetActorRef,
              committedAuthority === undefined || committedSpot === undefined
                ? null
                : committedActorOwnerFence(
                    session.state.actorId,
                    targetActorRef,
                    committedAuthority
                  )
            );
          } catch (error) {
            failures.push(error);
          }
          try {
            activation.commitActorDeparture(session.state.actorId);
          } catch (error) {
            failures.push(error);
          }
          try {
            await this.requireActorManager().completeRelocationSource(session.state);
          } catch (error) {
            failures.push(error);
          }
        }
        try {
          this.requireSpotManager().completeRelocationSource(meshName, activation.spotId);
        } catch (error) {
          failures.push(error);
        }
        if (failures.length > 0)
          throw failures.length === 1
            ? failures[0]
            : new AggregateError(failures, 'Spot source retirement failed.');
      },
      abortSeal: async (onCleanupError) => {
        const failures: unknown[] = [];
        const cleanupFailures: unknown[] = [];
        if (spotCapture !== undefined) {
          // Spot model §5.1: Continued completes while the source seal still holds jobs.
          if (readinessBoundaryConsumed) {
            try {
              await activation.completeConsumedRelocationBoundary(
                ZLinkSpotRelocationReadyOutcome.Continued
              );
            } catch (error) {
              cleanupFailures.push(error);
            }
          }
          try {
            if (!activation.abortRelocation(spotCapture)) {
              throw new Error(`Spot '${String(activation.spotId)}' relocation seal became stale.`);
            }
          } catch (error) {
            failures.push(error);
          }
        }
        if (spotMessageFollowSeal !== undefined) {
          try {
            this.restoreSpotIngress(meshName, activation, spotMessageFollowSeal);
          } catch (error) {
            cleanupFailures.push(error);
          }
        }
        for (const session of [...sessions].reverse()) {
          try {
            await session.prepared.rollback();
          } catch (error) {
            failures.push(error);
          }
        }
        if (failures.length !== 0) {
          throw new AggregateError(
            [...failures, ...cleanupFailures],
            'Spot relocation source rollback was incomplete.'
          );
        }
        if (cleanupFailures.length !== 0) {
          const cleanup = new AggregateError(
            cleanupFailures,
            'Spot relocation source rollback was incomplete.'
          );
          if (onCleanupError === undefined) throw cleanup;
          onCleanupError(cleanup);
        }
      },
      discardSeal: () =>
        this.discardSpotSeal(meshName, activation, spotCapture, spotMessageFollowSeal)
    };
    const relocationMetric =
      spotRegistration.relocation.kind === 'disabled'
        ? undefined
        : this.startSourceRelocationMetric(meshName, kind, spotRegistration.relocation.kind);
    let skipped = false;
    try {
      const waitForRelocationBoundary = (
        activation as unknown as {
          waitForRelocationBoundary?: (signal?: AbortSignal) => Promise<boolean>;
        }
      ).waitForRelocationBoundary;
      readinessBoundaryConsumed =
        waitForRelocationBoundary === undefined
          ? false
          : await waitForRelocationBoundary.call(activation, signal);
      // Host relocation §12: select a candidate for the Session seals.
      liveActorStates = actorStates.filter((state) => actorAuthorities.has(state.actorId));
      const settledMember = (state: ZLinkActorRuntimeState) =>
        isMember(state) && !state.isDestroying;
      for (;;) {
        for (const state of liveActorStates) {
          if (state.isDestroying) await this.shouldSkipClosingActor(state, false, signal);
        }
        liveActorStates = liveActorStates.filter(isMember);
        if (!liveActorStates.every(settledMember)) continue;
        try {
          destination = await selectDestination();
        } catch (error) {
          if (
            !(error instanceof ZLinkFrameworkException) ||
            error.kind !== ZLinkFrameworkErrorKind.Unavailable ||
            signal?.aborted === true ||
            liveActorStates.every(settledMember)
          ) {
            throw error;
          }
          continue;
        }
        await this.waitForRelocationBudgetHeadroom(String(destination.rid), signal);
        if (liveActorStates.every(settledMember)) break;
      }
      // Host relocation §12: sealed members determine placement and capture.
      const preparations = await Promise.allSettled(
        liveActorStates.map((state) =>
          this.prepareRelocationSession(
            state,
            false,
            signal,
            relocationWireId(aggregateId),
            destination
          )
        )
      );
      const failures: unknown[] = [];
      for (const preparation of preparations) {
        if (preparation.status === 'rejected') failures.push(preparation.reason);
        else if (preparation.value !== undefined) sessions.push(preparation.value);
      }
      if (failures.length === 1) throw failures[0];
      if (failures.length > 1) {
        throw new AggregateError(failures, 'Spot relocation source preparation failed.');
      }
      if (sessions.length !== liveActorStates.length) {
        liveActorStates = sessions.map((session) => session.state);
        await selectDestination(destination.rid);
      }
      const actorUnits = liveActorStates.map((state) =>
        this.actorCaptureUnit(state, actorAuthorities.get(state.actorId)!, sessions, false)
      );
      const memberships = liveActorStates.map((state) => ({
        actorKey: encodeAuthorityKey('actor', state.actorId).value,
        spotKey: spotKey.value,
        spotObjectGeneration: spotAuthority.objectGeneration,
        membershipEpoch: state.spotMembershipEpoch > 0n ? state.spotMembershipEpoch : 1n
      }));
      const captureOwner = this.sourceCaptureOwner(
        meshName,
        destination,
        aggregateId,
        spotAuthority
      );
      const captured =
        kind === 'user_spot'
          ? await captureOwner.captureUserSpotAggregate(
              aggregateId,
              1n,
              spotUnit,
              actorUnits,
              memberships,
              signal
            )
          : await captureOwner.captureInstanceSpotAggregate(aggregateId, 1n, spotUnit, signal);
      await this.runCoordinator(
        meshName,
        destination,
        spotAuthority,
        captured,
        signal,
        sessions,
        undefined,
        undefined,
        relocationMetric,
        {
          startedAt: interruptionStartedAt,
          executionMode: kind === 'user_spot' ? 'spot_wide' : undefined
        },
        () => this.freezeSpotBoundary(meshName, activation, spotMessageFollowSeal)
      );
      return 'relocated';
    } catch (error) {
      if (!sessionOwnership.handedToCapture && sessions.length > 0) {
        try {
          await spotUnit.abortSeal();
        } catch (rollbackError) {
          throw new AggregateError([error, rollbackError], 'Spot relocation rollback failed.');
        }
      }
      if (isObjectClosingError(error)) {
        skipped = true;
        return 'skipped';
      }
      if (
        readinessBoundaryConsumed &&
        !(error instanceof ServiceRelocationPostCommitError) &&
        !(error instanceof ServiceRelocationAuthorityError)
      ) {
        await activation
          .completeConsumedRelocationBoundary(ZLinkSpotRelocationReadyOutcome.Continued)
          .catch(() => undefined);
      }
      throw error;
    } finally {
      this.completeSourceRelocationMetric(relocationMetric, skipped ? 'source' : undefined);
      this.sourceRelocationIds.delete(aggregateId);
    }
  }

  async relocateStandaloneActor(
    meshName: string,
    state: ZLinkActorRuntimeState,
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal,
    targetMembership?: ZLinkSpotRouteTarget & {
      readonly spotKind: ZLinkSpotKind.Entry | ZLinkSpotKind.User;
      readonly spotObjectGeneration: bigint;
    },
    aggregateIdOverride?: string,
    profile?: SourceActorJoinProfile,
    /** Target's advertised relocation state chunk cap (Actor Join only; spec 15 §4.2). */
    advertisedReceiveChunkLimitBytes?: number,
    deadlineAtMs?: number,
    sourceOwner?: ZLinkLocationOwnerToken
  ): Promise<void> {
    if (
      (await this.relocateStandaloneActorUnit(
        meshName,
        state,
        target,
        targetApplicationVersion,
        signal,
        targetMembership,
        aggregateIdOverride,
        profile,
        advertisedReceiveChunkLimitBytes,
        deadlineAtMs,
        sourceOwner
      )) === 'skipped'
    ) {
      markCurrentRelocationUnitSkipped();
    }
  }

  private async relocateStandaloneActorUnit(
    meshName: string,
    state: ZLinkActorRuntimeState,
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal,
    targetMembership?: ZLinkSpotRouteTarget & {
      readonly spotKind: ZLinkSpotKind.Entry | ZLinkSpotKind.User;
      readonly spotObjectGeneration: bigint;
    },
    aggregateIdOverride?: string,
    profile?: SourceActorJoinProfile,
    /** Target's advertised relocation state chunk cap (Actor Join only; spec 15 §4.2). */
    advertisedReceiveChunkLimitBytes?: number,
    deadlineAtMs?: number,
    sourceOwner?: ZLinkLocationOwnerToken
  ): Promise<'relocated' | 'skipped'> {
    relocationDebug(
      'standalone_actor.begin',
      { actorId: state.actorId },
      this.options.diagnosticLease?.()
    );
    const retainSourceForActorJoin = profile !== undefined;
    const effectiveSourceOwner = sourceOwner ?? this.options.currentOwner();
    if (!retainSourceForActorJoin && state.isExecutionDiscarded) {
      throw this.createDiscardedActorRelocationError(state, effectiveSourceOwner);
    }
    if (await this.shouldSkipClosingActor(state, retainSourceForActorJoin, signal)) {
      return 'skipped';
    }
    const key = encodeAuthorityKey('actor', state.actorId);
    const reading = this.requireLocationStore().readAuthority(key, signal);
    const read = await (signal === undefined ? reading : raceAbort(reading, signal));
    signal?.throwIfAborted();
    if (read.kind !== 'snapshot') {
      if (!retainSourceForActorJoin && state.isExecutionDiscarded) {
        throw this.createDiscardedActorRelocationError(state, effectiveSourceOwner);
      }
      if (!retainSourceForActorJoin && (await this.shouldSkipClosingActor(state, false, signal))) {
        return 'skipped';
      }
      throw new ServiceRelocationAuthorityError(`Authority '${key.value}' is missing.`);
    }
    if (!retainSourceForActorJoin && state.isExecutionDiscarded) {
      throw this.createDiscardedActorRelocationError(state, effectiveSourceOwner);
    }
    if (await this.shouldSkipClosingActor(state, retainSourceForActorJoin, signal)) {
      return 'skipped';
    }
    if (!retainSourceForActorJoin && this.isLocalClosingAuthority(read, meshName, state, 'actor')) {
      return 'skipped';
    }
    const current = read;
    const authority = retainSourceForActorJoin
      ? await this.waitForPreviousTarget(key, current, aggregateIdOverride, signal)
      : current;
    const actorPolicy = this.actorRegistration(
      state.meshName ?? meshName,
      authority.allocation.stableType
    ).relocation.kind;
    target ??= await this.selectTarget(
      meshName,
      this.requireMeshNode(meshName).status().routingId,
      targetApplicationVersion,
      [
        {
          objectKind: 'actor',
          stableType: authority.allocation.stableType,
          policy: actorPolicy,
          count: 1
        }
      ],
      signal,
      targetMembership?.targetNodeRid
    );
    const sessions: SourceActorSession[] = [];
    const membershipSpotId =
      targetMembership?.spotId ?? ((target.entrySpotId ?? String(target.rid)) as RoutingId);
    const aggregateId = aggregateIdOverride ?? this.reserveRelocationId();
    const unit = this.actorCaptureUnit(
      state,
      authority,
      sessions,
      true,
      target,
      meshName,
      targetMembership,
      relocationWireId(aggregateId),
      profile
    );
    const membership: ServiceRelocationMembership = {
      actorKey: encodeAuthorityKey('actor', state.actorId).value,
      spotKey: encodeAuthorityKey('user_spot', String(membershipSpotId)).value,
      spotObjectGeneration: targetMembership?.spotObjectGeneration ?? target.lifecycleGeneration,
      membershipEpoch: state.spotMembershipEpoch > 0n ? state.spotMembershipEpoch : 1n
    };
    let interruptionStartedAt: number | undefined;
    const measuredUnit: ServiceRelocationCaptureUnit = {
      ...unit,
      seal: async (captureSignal) => {
        interruptionStartedAt = performance.now();
        return unit.seal(captureSignal);
      }
    };
    const relocationMetric =
      actorPolicy === 'disabled'
        ? undefined
        : this.startSourceRelocationMetric(meshName, 'actor', actorPolicy, state.actorId);
    let skipped = false;
    try {
      if (isRelocationDebugEnabled()) {
        relocationDebug(
          'standalone_actor.wait_budget',
          {
            actorId: state.actorId,
            targetRid: String(target.rid)
          },
          this.options.diagnosticLease?.()
        );
      }
      await this.waitForRelocationBudgetHeadroom(String(target.rid), signal);
      if (!retainSourceForActorJoin && state.isExecutionDiscarded) {
        throw this.createDiscardedActorRelocationError(state, effectiveSourceOwner);
      }
      if (await this.shouldSkipClosingActor(state, retainSourceForActorJoin, signal)) {
        skipped = true;
        return 'skipped';
      }
      relocationDebug(
        'standalone_actor.capture_begin',
        { actorId: state.actorId },
        this.options.diagnosticLease?.()
      );
      const captured = await this.sourceCaptureOwner(
        meshName,
        target,
        aggregateId,
        authority
      ).captureStandaloneActor(aggregateId, 1n, measuredUnit, membership, signal);
      relocationDebug(
        'standalone_actor.capture_complete',
        { actorId: state.actorId },
        this.options.diagnosticLease?.()
      );
      const sourceMembership =
        profile === undefined ? undefined : previousActorMembership(authority);
      if (profile !== undefined && sourceMembership !== undefined) {
        const previous = this.findActorJoinSourceLeave(
          meshName,
          profile.targetNodeRid,
          profile.targetNodeGeneration,
          profile.sourceActorRef.actorId,
          profile.sourceActorRef.generation,
          sourceMembership
        );
        if (previous !== undefined) delete previous[1].sourceMembership;
        profile.sourceMembership = sourceMembership;
        profile.sourceAuthorityOwnerGeneration = authority.authorityOwnerGeneration;
      }
      await this.runCoordinator(
        meshName,
        target,
        authority,
        captured,
        signal,
        sessions,
        advertisedReceiveChunkLimitBytes,
        deadlineAtMs,
        relocationMetric,
        { startedAt: interruptionStartedAt }
      );
      return 'relocated';
    } catch (error) {
      if (isObjectClosingError(error)) {
        skipped = true;
        return 'skipped';
      }
      throw error;
    } finally {
      this.completeSourceRelocationMetric(relocationMetric, skipped ? 'source' : undefined);
      if (aggregateIdOverride === undefined) this.sourceRelocationIds.delete(aggregateId);
    }
  }

  async relocatePerActorSpotShell(
    meshName: string,
    activation: ZLinkSpotActivation,
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    if (
      (await this.relocatePerActorSpotShellUnit(
        meshName,
        activation,
        target,
        targetApplicationVersion,
        signal
      )) === 'skipped'
    ) {
      markCurrentRelocationUnitSkipped();
    }
  }

  private async relocatePerActorSpotShellUnit(
    meshName: string,
    activation: ZLinkSpotActivation,
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal
  ): Promise<'relocated' | 'skipped'> {
    if ((await this.ensureSpotActivationRelocatable(meshName, activation, signal)) === 'skipped') {
      return 'skipped';
    }
    const entry = { enteredCore: false };
    try {
      return await activation.serial.executeControlLifecycleOperation(() => {
        entry.enteredCore = true;
        return this.relocatePerActorSpotShellCore(
          meshName,
          activation,
          target,
          targetApplicationVersion,
          signal
        );
      });
    } catch (error) {
      if (!entry.enteredCore && this.isCapturedSpotClosingOrClosed(meshName, activation)) {
        return 'skipped';
      }
      throw error;
    }
  }

  private async relocatePerActorSpotShellCore(
    meshName: string,
    activation: ZLinkSpotActivation,
    target: ZLinkMeshNodeDescriptor | undefined,
    targetApplicationVersion: bigint | undefined,
    signal?: AbortSignal
  ): Promise<'relocated' | 'skipped'> {
    if ((await this.ensureSpotActivationRelocatable(meshName, activation, signal)) === 'skipped') {
      return 'skipped';
    }
    const spotKey = encodeAuthorityKey('user_spot', String(activation.spotId));
    const readSpotAuthority = await this.requireLocationStore().readAuthority(spotKey, signal);
    if (readSpotAuthority.kind !== 'snapshot') {
      if (this.isCapturedSpotClosingOrClosed(meshName, activation)) {
        return 'skipped';
      }
      throw new Error(`Authority '${spotKey.value}' is missing.`);
    }
    const spotAuthority = await this.waitForPreviousTarget(
      spotKey,
      readSpotAuthority,
      undefined,
      signal
    );
    if (this.isLocalClosingAuthority(spotAuthority, meshName, activation, 'user_spot')) {
      return 'skipped';
    }
    const spotRegistration = this.spotRegistration(
      meshName,
      'user_spot',
      spotAuthority.allocation.stableType
    );
    if (target === undefined) {
      const actors = this.requireActorManager();
      const memberRequirements: RelocationTargetRequirement[] = [];
      for (const actorId of activation.memberActorIds()) {
        const stableType = actors.getState(actorId)?.actorType;
        if (stableType === undefined) continue;
        memberRequirements.push({
          objectKind: 'actor',
          stableType,
          policy: this.actorRegistration(meshName, stableType).relocation.kind,
          count: 1
        });
      }
      target = await this.selectTarget(
        meshName,
        this.requireMeshNode(meshName).status().routingId,
        targetApplicationVersion,
        relocationTargetRequirements([
          {
            objectKind: 'user_spot',
            stableType: spotAuthority.allocation.stableType,
            policy: spotRegistration.relocation.kind,
            count: 1
          },
          ...memberRequirements
        ]),
        signal
      );
    }
    let spotCapture: Awaited<ReturnType<ZLinkSpotActivation['captureRelocation']>> | undefined;
    let spotMessageFollowSeal: ServiceSpotMessageFollowSeal | undefined;
    let interruptionStartedAt: number | undefined;
    const spotUnit: ServiceRelocationCaptureUnit = {
      authorityKey: spotKey.value,
      objectKind: 'user_spot',
      stableType: spotAuthority.allocation.stableType,
      objectGeneration: spotAuthority.objectGeneration,
      authorityOwnerGeneration: spotAuthority.authorityOwnerGeneration,
      seal: async (captureSignal) => {
        const { spotCaptureOperation } = await this.afterSpotCloseDecision(
          meshName,
          activation.spotId,
          () => {
            interruptionStartedAt = performance.now();
            spotMessageFollowSeal = this.sealSpotMessageFollow(meshName, spotAuthority, activation);
            return { spotCaptureOperation: activation.captureRelocation(captureSignal) };
          },
          captureSignal
        );
        spotCapture = await spotCaptureOperation;
        return {
          boundSessionState: Buffer.alloc(0),
          queuedMessages: await this.captureSpotIngress(meshName, spotMessageFollowSeal),
          timers: []
        };
      },
      // PerActor User Spots are stateless shells. Application state and the
      // Spot relocation adapter are intentionally not part of this unit.
      captureApplicationState: async () => Buffer.alloc(0),
      commitSeal: async (followAuthorities) => {
        await this.retireSpotSeal(
          meshName,
          activation,
          spotCapture,
          spotMessageFollowSeal,
          followAuthorities.get(spotKey.value)
        );
        this.requireSpotManager().completeRelocationSource(meshName, activation.spotId);
      },
      abortSeal: async (onCleanupError) => {
        if (spotCapture !== undefined && !activation.abortRelocation(spotCapture)) {
          throw new Error(
            `PerActor Spot '${String(activation.spotId)}' relocation seal became stale.`
          );
        }
        if (spotMessageFollowSeal !== undefined) {
          try {
            this.restoreSpotIngress(meshName, activation, spotMessageFollowSeal);
          } catch (error) {
            if (onCleanupError === undefined) throw error;
            onCleanupError(error);
          }
        }
      },
      discardSeal: () =>
        this.discardSpotSeal(meshName, activation, spotCapture, spotMessageFollowSeal)
    };
    const aggregateId = this.reserveRelocationId();
    const relocationMetric =
      spotRegistration.relocation.kind === 'disabled'
        ? undefined
        : this.startSourceRelocationMetric(meshName, 'user_spot', spotRegistration.relocation.kind);
    let skipped = false;
    try {
      await this.waitForRelocationBudgetHeadroom(String(target.rid), signal);
      const captured = await this.sourceCaptureOwner(
        meshName,
        target,
        aggregateId,
        spotAuthority
      ).captureUserSpotAggregate(aggregateId, 1n, spotUnit, [], [], signal);
      await this.runCoordinator(
        meshName,
        target,
        spotAuthority,
        captured,
        signal,
        [],
        undefined,
        undefined,
        relocationMetric,
        { startedAt: interruptionStartedAt, executionMode: 'per_actor' },
        () => this.freezeSpotBoundary(meshName, activation, spotMessageFollowSeal)
      );
      return 'relocated';
    } catch (error) {
      if (isObjectClosingError(error)) {
        skipped = true;
        return 'skipped';
      }
      throw error;
    } finally {
      this.completeSourceRelocationMetric(relocationMetric, skipped ? 'source' : undefined);
      this.sourceRelocationIds.delete(aggregateId);
    }
  }

  private async prepareRelocationSession(
    state: ZLinkActorRuntimeState,
    manageMembership: boolean,
    signal?: AbortSignal,
    sessionRelocation?: ServiceWireOperationId,
    target?: ZLinkMeshNodeDescriptor,
    profile?: SourceActorJoinProfile
  ): Promise<SourceActorSession | undefined> {
    for (let attempt = 0; ; attempt += 1) {
      if (profile === undefined && state.isExecutionDiscarded) {
        throw this.createDiscardedActorRelocationError(state);
      }
      if (
        profile === undefined &&
        (state.isDestroying || this.isActorClosingOrGone(state)) &&
        (await this.shouldSkipClosingActor(state, false, signal))
      ) {
        return undefined;
      }
      const destroyAttemptBefore = state.destroyAttemptSequence;
      try {
        return {
          state,
          actor: state.actor!,
          prepared: await this.options.actorTransfer.prepareMaintenanceSession(
            state.actor!,
            state,
            signal,
            manageMembership,
            sessionRelocation,
            target,
            profile?.operationId
          )
        };
      } catch (error) {
        if (
          profile === undefined &&
          (this.isActorClosingOrGone(state) ||
            state.destroyAttemptSequence !== destroyAttemptBefore)
        ) {
          if (await this.shouldSkipClosingActor(state, false, signal)) {
            return undefined;
          }
          if (attempt === 0 && !state.isMoving) continue;
        }
        throw error;
      }
    }
  }

  private actorCaptureUnit(
    state: ZLinkActorRuntimeState,
    authority: ZLinkAuthoritySnapshot,
    sessions: SourceActorSession[],
    prepareOwnSession: boolean,
    target?: ZLinkMeshNodeDescriptor,
    meshName?: string,
    targetMembership?: ZLinkSpotRouteTarget,
    sessionRelocation?: ServiceWireOperationId,
    profile?: SourceActorJoinProfile
  ): ServiceRelocationCaptureUnit {
    const registration = this.actorRegistration(
      state.meshName ?? meshName ?? '',
      state.actorType ?? authority.allocation.stableType
    );
    // Spot capture owns its members' sessions. A root Actor owns its own
    // session, including when relocateActorJoin delegates to root Actor capture.
    let ownSession: SourceActorSession | undefined;
    // Host relocation §10.2: the last Actor to leave a relocated Spot also ends its source Spot.
    const retireSourceActor = async (sourceSpotId: RoutingId | undefined): Promise<void> => {
      try {
        await this.requireActorManager().completeRelocationSource(state);
      } finally {
        if (meshName !== undefined && sourceSpotId !== undefined)
          this.requireSpotManager().completeRelocationSource(meshName, sourceSpotId);
      }
    };
    return {
      authorityKey: encodeAuthorityKey('actor', state.actorId).value,
      objectKind: 'actor',
      stableType: authority.allocation.stableType,
      objectGeneration: authority.objectGeneration,
      authorityOwnerGeneration: authority.authorityOwnerGeneration,
      seal: async (signal) => {
        if (prepareOwnSession) {
          ownSession = await this.prepareRelocationSession(
            state,
            true,
            signal,
            sessionRelocation,
            target,
            profile
          );
          if (ownSession === undefined) {
            throw new ServiceRelocationObjectClosingError(`Actor '${state.actorId}' is closing.`);
          }
          sessions.push(ownSession);
        }
        const prepared = prepareOwnSession
          ? ownSession
          : sessions.find((value) => value.state === state);
        return {
          boundSessionState: Buffer.alloc(0),
          ...(prepared?.prepared.target?.serviceWireRelocation === undefined
            ? {}
            : {
                sessionBinding: {
                  participantId: 1n,
                  sessionOwnerNodeRid: Buffer.from(
                    encodeRoutingIdStorageHex(prepared.prepared.target.sessionNodeRid!),
                    'hex'
                  ),
                  sessionOwnerNodeGeneration:
                    prepared.prepared.target.serviceWireRelocation.session
                      .sessionOwnerNodeGeneration,
                  sessionOwnerId:
                    prepared.prepared.target.serviceWireRelocation.session.sessionOwnerId,
                  sessionOwnerLeaseGeneration:
                    prepared.prepared.target.serviceWireRelocation.session
                      .sessionOwnerLeaseGeneration,
                  sessionRid: Buffer.from(
                    encodeRoutingIdStorageHex(prepared.prepared.target.sessionRid!),
                    'hex'
                  ),
                  bindingGeneration:
                    prepared.prepared.target.serviceWireRelocation.session.bindingGeneration
                }
              }),
          queuedMessages: encodeHandoffQueuedMessages(prepared?.prepared.handoffBacklog ?? []),
          timers: []
        };
      },
      // The sealed Session identity is part of the canonical participant vector.
      captureApplicationState: async (signal) => {
        // Host relocation §7: an Actor unit moves after its current turn. A Join already runs
        // behind that turn, and a Spot aggregate waits at the Spot's own seal.
        if (prepareOwnSession && profile === undefined) {
          const turnEnded = this.requireSpotManager().executeActorTurn(
            state.meshName ?? meshName ?? '',
            state.spotId,
            state.actorId,
            () => Promise.resolve()
          );
          await awaitWithAbort(turnEnded, signal);
        }
        return await this.captureApplication(registration.relocation, state.actor!, signal);
      },
      commitSeal: async (followAuthorities) => {
        if (
          !prepareOwnSession ||
          ownSession === undefined ||
          target === undefined ||
          meshName === undefined
        )
          return;
        const sourceSpotId = state.spotId;
        const failures: unknown[] = [];
        try {
          const committedAuthority = followAuthorities.get(
            encodeAuthorityKey('actor', state.actorId).value
          );
          const targetActorRef = {
            actorId: state.actorId,
            objectGeneration: authority.objectGeneration,
            meshName,
            nodeRid: target.rid
          };
          await ownSession.prepared.commit(
            targetMembership ?? {
              routerChannelId: meshName,
              targetNodeRid: target.rid,
              spotId: (target.entrySpotId ?? String(target.rid)) as RoutingId,
              spotKind: ZLinkSpotKind.Entry
            },
            targetActorRef,
            committedAuthority === undefined
              ? null
              : committedActorOwnerFence(state.actorId, targetActorRef, committedAuthority)
          );
        } catch (error) {
          failures.push(error);
        }
        try {
          if (profile !== undefined) {
            this.requireActorManager().detachRelocationSource(state);
          } else {
            await retireSourceActor(sourceSpotId);
          }
        } catch (error) {
          failures.push(error);
        }
        if (failures.length > 0)
          throw failures.length === 1
            ? failures[0]
            : new AggregateError(failures, 'Actor source retirement failed.');
      },
      abortSeal: async () => {
        if (prepareOwnSession && ownSession !== undefined) await ownSession.prepared.rollback();
      },
      discardSeal: async (reason) => {
        if (!prepareOwnSession) {
          await sessions.find((value) => value.state === state)?.prepared.discard(reason);
          return;
        }
        const sourceSpotId = state.spotId;
        await ownSession?.prepared.discard(reason, () => retireSourceActor(sourceSpotId));
      }
    };
  }

  private reserveRelocationId(): string {
    const id = createServiceRelocationId(
      (candidate) =>
        this.sourceRelocationIds.has(candidate) || this.findTargetStage(candidate) !== undefined
    );
    this.sourceRelocationIds.add(id);
    return id;
  }

  private reserveExactRelocationId(id: string): void {
    if (this.sourceRelocationIds.has(id) || this.findTargetStage(id) !== undefined) {
      throw new Error(`Actor Join relocation '${id}' is already active.`);
    }
    this.sourceRelocationIds.add(id);
  }

  activeJoinedActorRelocationId(actorId: string): string | undefined {
    if (this.activeActorJoinFinalizations.size === 0) return undefined;
    return this.activeActorJoinFinalizations.get(actorId)?.staging.envelope.aggregateId;
  }

  async awaitPreviousActorRelocation(
    actorId: string,
    signal?: AbortSignal,
    exemptRelocationId?: string
  ): Promise<void> {
    const store = this.options.locationStore();
    if (store === undefined) return;
    const key = encodeAuthorityKey('actor', actorId);
    const read = requireAuthority(store, key, signal);
    const current = await (signal === undefined ? read : raceAbort(read, signal));
    signal?.throwIfAborted();
    await this.waitForPreviousTarget(key, current, exemptRelocationId, signal);
  }

  private findTargetStage(relocationId: string): LocalStage | undefined {
    const wire = relocationWireId(relocationId);
    const prefix = `${wire.high}:${wire.low}:`;
    for (const [key, stage] of this.targetStages) {
      if (key.startsWith(prefix)) return stage;
    }
    return undefined;
  }

  private async waitForPreviousTarget(
    key: ZLinkAuthorityKey,
    authority: ZLinkAuthoritySnapshot,
    relocationId: string | undefined,
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot> {
    const previous = authority.relocation;
    if (
      previous !== undefined &&
      (previous.relocationId === relocationId ||
        !hasReachedAuthorityRelocationPhase(previous, 'committed'))
    ) {
      return authority;
    }
    // An earlier participant may already be clear while its siblings are still pending.
    const targetStage =
      previous === undefined
        ? [...this.targetStages.values()].find(
            (stage) =>
              stage.staging.envelope.aggregateId !== relocationId &&
              stage.committedRows !== undefined &&
              stage.staging.hidden.has(key.value)
          )
        : this.findTargetStage(previous.relocationId);
    const terminal = targetStage?.terminal;
    if (terminal === undefined && !isFinishingTargetRelocation(previous)) return authority;
    if (terminal !== undefined)
      await (signal === undefined ? terminal : raceAbort(terminal, signal));

    if (this.relocationStopping() || this.cleanupStop.signal.aborted) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.ShuttingDown,
        'The relocation target is shutting down.'
      );
    }
    if (targetStage !== undefined && this.cleanupStopped(targetStage)) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'The previous relocation target owner lease ended.'
      );
    }
    // The target may have finished between the first Store read and the local lookup.
    signal?.throwIfAborted();
    const read = requireAuthority(this.requireLocationStore(), key, signal);
    const current = await (signal === undefined ? read : raceAbort(read, signal));
    signal?.throwIfAborted();
    requireUnchangedSourceAuthority(current, authority, authority);
    if (previous !== undefined && current.relocation?.relocationId === previous.relocationId) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'The previous relocation still owns capture progress and has no active local target flow.'
      );
    }
    return current;
  }

  private sourceCaptureOwner(
    meshName: string,
    target: ZLinkMeshNodeDescriptor,
    relocationId: string,
    primary: ZLinkAuthoritySnapshot
  ): ServiceRelocationObjectCaptureOwner {
    const node = this.requireMeshNode(meshName).status();
    const nodeRid = encodeRoutingIdStorageHex(node.routingId);
    const store = this.requireLocationStore();
    return new ServiceRelocationObjectCaptureOwner(
      undefined,
      async (phase, units, memberships, aggregateGeneration, signal) => {
        // Capture units list the representative authority first.
        const representative = units[0]!;
        const keyValue = representative.authorityKey;
        const key = { value: keyValue } as ZLinkAuthorityKey;
        const current = await requireAuthority(store, key, signal);
        requireUnchangedSourceAuthority(current, representative, primary);
        if (phase === 'aborted' && current.relocation?.relocationId !== relocationId) {
          return this.markSourceAuthorityAborted(
            { key: keyValue, objectKind: current.allocation.objectKind },
            current,
            {
              aggregateId: { value: relocationId } as ZLinkAggregateId,
              aggregateGeneration
            },
            false
          );
        }
        const previous = current.relocation;
        const replaceAborted =
          phase === 'preparing' &&
          isStandaloneActorRelocation(current.allocation.objectKind, units.length) &&
          previous?.phase === 'aborted' &&
          previous.relocationId !== relocationId &&
          previous.source.ownerId === current.ownerId &&
          previous.source.ownerLeaseGeneration === current.ownerLeaseGeneration &&
          previous.source.nodeRid === nodeRid &&
          previous.source.nodeGeneration === node.lifecycleGeneration;
        if (
          (previous !== undefined &&
            !replaceAborted &&
            (previous.relocationId !== relocationId ||
              (previous.phase === 'aborted' && phase !== 'aborted'))) ||
          this.codec.read(current.payload) !== undefined
        ) {
          throw new Error(
            'Relocation requires the previous operation to finish before upgrade or replacement.'
          );
        }
        let digest = current.relocation?.sourceInventorySha256;
        if (phase === 'preparing') {
          if (current.storeVersion.value !== primary.storeVersion.value) {
            throw new Error('Relocation source authority changed before capture publication.');
          }
          if (isStandaloneActorRelocation(current.allocation.objectKind, units.length)) {
            digest = standaloneActorInventoryDigest(key, current.storeVersion, current.payload);
          } else {
            const authorities = new Map([[keyValue, current]]);
            for (const unit of units.slice(1)) {
              const member = await requireAuthority(
                store,
                { value: unit.authorityKey } as ZLinkAuthorityKey,
                signal
              );
              requireUnchangedSourceAuthority(member, unit, primary);
              authorities.set(unit.authorityKey, member);
            }
            const membershipByActor = new Map(
              memberships.map((membership) => [membership.actorKey, membership])
            );
            const participants = [...authorities]
              .sort(([left], [right]) => compareInventoryAuthorityKeys(left, right))
              .map(([key, current]) => {
                const membership = membershipByActor.get(key);
                return {
                  authorityKey: { value: key } as ZLinkAuthorityKey,
                  expectedStoreVersion: current.storeVersion,
                  ownerTransition: 'newOwner' as const,
                  authorityPayload: Buffer.from(current.payload),
                  membershipMutation: encodeMembershipMutation(membership)
                };
              });
            if (store.storeAggregateInventory === undefined) {
              throw new Error('Location Store cannot seal relocation inventory.');
            }
            digest = await store.storeAggregateInventory(
              {
                aggregateId: { value: relocationId } as ZLinkAggregateId,
                aggregateGeneration,
                participants
              },
              signal
            );
          }
        }
        if (phase === 'aborted') {
          const participant = { key: keyValue, objectKind: current.allocation.objectKind };
          return this.markSourceAuthorityAborted(participant, current, {
            aggregateId: { value: relocationId } as ZLinkAggregateId,
            aggregateGeneration
          });
        }
        if (digest === undefined) throw new Error('Relocation source inventory was not sealed.');
        const result = await this.writeOwnedAuthority(key, current.storeVersion, {
          kind: 'put',
          generationTransition: 'preserve',
          payload: current.payload,
          relocation: {
            relocationId,
            phase,
            source: {
              nodeRid,
              nodeGeneration: node.lifecycleGeneration,
              ownerId: current.ownerId,
              ownerLeaseGeneration: current.ownerLeaseGeneration
            },
            target: null,
            coordinator: {
              nodeRid,
              nodeGeneration: node.lifecycleGeneration,
              ownerId: primary.ownerId,
              ownerLeaseGeneration: primary.ownerLeaseGeneration,
              expectedStoreVersion: primary.storeVersion.value
            },
            sourceInventorySha256: digest,
            applicationVersion: target.applicationVersion
          }
        });
        if (result.kind !== 'stored') throw new Error('Relocation source progress CAS failed.');
      }
    );
  }

  private isTargetOwnerStillActive(target: {
    readonly ownerId: string;
    readonly ownerLeaseGeneration: bigint;
  }): boolean {
    if (typeof this.options.currentOwner !== 'function') return true;
    const current = this.options.currentOwner();
    return (
      current !== undefined &&
      current.ownerId === target.ownerId &&
      current.leaseGeneration === target.ownerLeaseGeneration
    );
  }

  private cleanupStopped(stage: LocalStage, signal?: AbortSignal): boolean {
    return (
      this.relocationStopping() ||
      this.cleanupStop.signal.aborted ||
      this.options.cleanupLeaseUsable?.() === false ||
      this.targetPublicationStop.signal.aborted ||
      signal?.aborted === true ||
      (typeof this.options.currentOwner === 'function' &&
        !this.isTargetOwnerStillActive(stage.offer.prepare.target))
    );
  }

  private async advanceParticipant(
    stage: LocalStage,
    participant: CleanupParticipant,
    phase: 'activating' | 'activated' | 'cleaning' | 'completed',
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot | undefined> {
    const key = { value: participant.key } as ZLinkAuthorityKey;
    const expected = stage.committedRows?.get(participant.key);
    const store = this.requireLocationStore();
    if (this.cleanupStopped(stage, signal)) return undefined;
    let current = await store.readAuthority(key, signal);
    signal?.throwIfAborted();
    if (current.kind !== 'snapshot') return undefined;
    if (expected !== undefined) {
      if (!sameAuthorityOwner(current, expected, expected)) return undefined;
    } else {
      const target = stage.offer.prepare.target;
      if (
        current.ownerId !== target.ownerId ||
        current.ownerLeaseGeneration !== target.ownerLeaseGeneration
      )
        return undefined;
    }
    if (current.relocation?.relocationId !== stage.staging.envelope.aggregateId) return undefined;
    // A failed marker write can leave this participant several phases behind dispatch.
    for (const next of ['activating', 'activated', 'cleaning', 'completed'] as const) {
      if (current.relocation === undefined) return current;
      if (!hasReachedAuthorityRelocationPhase(current.relocation, next)) {
        if (this.cleanupStopped(stage, signal)) return undefined;
        const result = await this.writeOwnedAuthority(
          key,
          current.storeVersion,
          {
            kind: 'put',
            generationTransition: 'preserve',
            payload: current.payload,
            relocation: { ...current.relocation, phase: next }
          },
          signal
        );
        if (result.kind !== 'stored') throw new Error('Relocation target progress CAS failed.');
        current = { ...result, kind: 'snapshot' };
      }
      if (next === phase) break;
    }
    return current;
  }

  /** @internal */
  async targetProgress(
    stage: LocalStage,
    authority: ZLinkAuthoritySnapshot,
    phase: 'activating' | 'activated' | 'cleaning' | 'completed',
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot> {
    if (authority.relocation === undefined) return authority;
    let primary = authority;
    for (const participant of stage.staging.envelope.participants) {
      if (stage.pendingCleanup?.has(participant.key) === true) continue;
      try {
        const current = await this.advanceParticipant(stage, participant, phase, signal);
        if (current !== undefined && participant.key === stage.staging.primaryAuthorityKey.value) {
          primary = current;
        }
      } catch (error) {
        if (stage.committedRows === undefined) throw error;
        (stage.pendingCleanup ??= new Map()).set(participant.key, participant);
      }
    }
    return primary;
  }

  async runCoordinator(
    meshName: string,
    target: ZLinkMeshNodeDescriptor,
    primary: ZLinkAuthoritySnapshot,
    captured: ServiceCapturedObjectRelocation,
    signal?: AbortSignal,
    sessions: readonly SourceActorSession[] = [],
    /** Target's advertised relocation state chunk cap (Actor Join only; spec 15 §4.2). */
    advertisedReceiveChunkLimitBytes?: number,
    controlDeadlineAtMs = performance.now() + RELOCATION_OPERATION_TIMEOUT_MS,
    relocationMetric?: ZLinkRelocationMetricOperation,
    interruption?: {
      readonly startedAt: number | undefined;
      readonly executionMode?: 'spot_wide' | 'per_actor';
    },
    freezeSpotRelay?: () => Promise<readonly ServiceWireFrozenRecord[]>
  ): Promise<void> {
    if (isRelocationDebugEnabled()) {
      relocationDebug(
        'coordinator.begin',
        {
          aggregateId: captured.envelope.aggregateId,
          targetRid: String(target.rid)
        },
        this.options.diagnosticLease?.()
      );
    }
    const localStatus = this.requireMeshNode(meshName).status();
    const coordinator = {
      ownerId: primary.ownerId,
      leaseGeneration: primary.ownerLeaseGeneration,
      nodeRid: localStatus.routingId,
      nodeGeneration: localStatus.lifecycleGeneration,
      expectedAuthorityStoreVersion: primary.storeVersion.value
    } satisfies ServiceWireRelocationCoordinatorFence;
    const targetFence = {
      nodeRid: target.rid,
      nodeGeneration: target.lifecycleGeneration,
      ownerId: target.ownerId,
      ownerLeaseGeneration: target.leaseGeneration
    } satisfies ServiceWireRelocationTarget;
    const relocation = relocationWireId(captured.envelope.aggregateId);
    const object = relocationObject(captured.envelope);
    // The first target attempt is independent of the target node lifecycle generation (§8.1).
    const targetAttemptGeneration = FIRST_TARGET_ATTEMPT_GENERATION;
    const relayAuthorityId = wireIdText(relocationWireId(captured.envelope.aggregateId));
    // The captured payload stays in source memory: this copy is the only
    // handoff original until the cutover submit terminal and the
    // retransmission window end (spec 28 §4.2).
    const canonicalEnvelope = canonicalizeCapturedHandoffBacklog(
      captured.envelope,
      coordinator,
      targetFence,
      meshName
    );
    const actorJoinProfile = this.sourceActorJoinProfiles.get(captured.envelope.aggregateId);
    const transportEnvelope =
      actorJoinProfile?.canonicalRecovery === undefined
        ? canonicalEnvelope
        : appendCanonicalActorJoinRecovery(
            canonicalEnvelope,
            actorJoinProfile,
            coordinator,
            primary
          );
    const encoded = encodeServiceRelocationEnvelope(transportEnvelope, target.applicationVersion);
    relocationMetric?.recordBytes(encoded.byteLength);
    const limits = this.relocationLimits();
    // Actor Join threads the target's admission-time advertised cap in;
    // other relocation paths have no such negotiation and fall back to the
    // configured limit unchanged (spec 15 §4.2).
    const chunkLimitBytes = effectiveActorJoinChunkLimitBytes(
      limits.relocationPayloadChunkLimitBytes,
      advertisedReceiveChunkLimitBytes
    );
    const plan = planRelocationChunks(encoded, chunkLimitBytes);
    // Host shutdown can end the Restore wait and require source settlement.
    // Caller cancellation alone does not advance the Preserve deadline.
    const shutdown = this.options.shutdownRequested?.();
    const combinedRestoreSignal =
      shutdown !== undefined && signal !== undefined
        ? combineAbortSignals([shutdown, signal])
        : undefined;
    const restoreSignal = combinedRestoreSignal?.signal ?? shutdown ?? signal;
    let settlement:
      Awaited<ReturnType<ZLinkHostServiceRelocationRuntime['settleSourceAuthority']>> | undefined =
      'source' as
        Awaited<ReturnType<ZLinkHostServiceRelocationRuntime['settleSourceAuthority']>> | undefined;
    let failure: { readonly error: unknown } | undefined;
    let window: SourceCutoverWindow | undefined;
    let relayReadyAccepted = false;
    try {
      try {
        const prepare = {
          kind: 'prepare',
          relocation,
          targetAttemptGeneration,
          coordinator,
          target: targetFence,
          initiatorRole: 'source',
          object,
          sourceNodeRid: coordinator.nodeRid,
          sourceNodeGeneration: coordinator.nodeGeneration,
          payloadTotalLength: BigInt(plan.totalLength),
          payloadChunkCount: plan.chunkCount,
          payloadChecksumCrc32c: plan.checksumCrc32c,
          applicationVersion: target.applicationVersion,
          deadlineUnixMs: BigInt(
            Date.now() + Math.max(0, Math.ceil(controlDeadlineAtMs - performance.now()))
          )
        } satisfies ServiceMaintenanceRelocationPrepare;
        // Start the Restore request first (it also registers the temporary
        // queue and the assembly on the target), then stream the payload chunks
        // on the same ordered connection. The Ready reply arrives only after
        // the target assembled, verified, and restored the payload.
        await Promise.all(
          sessions.map(({ prepared }) => this.confirmSessionOrder(prepared.target, restoreSignal))
        );
        const ready = await this.sendControl(
          meshName,
          target.rid,
          prepare,
          restoreSignal,
          controlDeadlineAtMs,
          async (attemptSignal) => {
            settlement = undefined;
            relocationDebug(
              'coordinator.state_transfer_begin',
              {
                aggregateId: captured.envelope.aggregateId
              },
              this.options.diagnosticLease?.()
            );
            await this.sendRelocationStateChunks(
              meshName,
              target,
              prepare,
              encoded,
              plan,
              attemptSignal
            );
            relocationDebug(
              'coordinator.await_ready',
              {
                aggregateId: captured.envelope.aggregateId
              },
              this.options.diagnosticLease?.()
            );
          }
        );
        if (ready.kind === 'failed') {
          settlement = 'source';
          throw relocationFailureException(ready);
        }
        validateControlResponse(prepare, ready);
        relocationDebug(
          'coordinator.ready_received',
          {
            aggregateId: captured.envelope.aggregateId
          },
          this.options.diagnosticLease?.()
        );
        relayReadyAccepted = true;
        actorJoinProfile?.relayReady();

        const boundaryBatch: Array<{
          readonly frame: readonly Uint8Array[];
          readonly recordBytes: Uint8Array;
        }> = [];
        const appendRelay = (
          object: ServiceWireRelocationObject,
          frozenRecord: ServiceWireFrozenRecord
        ) => {
          const data = {
            kind: 'data',
            relocation,
            targetAttemptGeneration,
            coordinator,
            senderRole: 'source',
            object,
            frozenRecord
          } satisfies ServiceMaintenanceRelocationData;
          boundaryBatch.push(encodeMaintenanceRelocationData(data));
        };
        if (freezeSpotRelay !== undefined) {
          for (const record of await freezeSpotRelay()) appendRelay(object, record);
        }
        for (const session of sessions) {
          const participant = captured.envelope.participants.find(
            (value) =>
              value.objectKind === 'actor' &&
              decodeAuthorityKey({ value: value.key } as ZLinkAuthorityKey).globalId ===
                session.state.actorId
          );
          if (participant === undefined) {
            throw new Error(
              `Relocation Actor '${session.state.actorId}' is missing from its envelope.`
            );
          }
          for (const packet of session.prepared.takeRelocationRelay()) {
            const frozenRecord = canonicalRelayFrozenRecord(
              participant,
              packet,
              coordinator,
              targetFence,
              meshName
            );
            appendRelay(relocationObjectForParticipant(participant), frozenRecord);
          }
        }
        const cutoverFrame = encodeServiceRelocationControlRequest({
          kind: 'cutover',
          relocation,
          targetAttemptGeneration,
          coordinator,
          senderRole: 'source',
          object,
          boundaryRecordCount: BigInt(boundaryBatch.length),
          boundaryChecksumCrc32c: computeBoundaryChecksum(
            boundaryBatch.map(({ recordBytes }) => recordBytes)
          )
        });
        // The cutover submit result is not the authority result. The memory
        // copy of the boundary batch and cutover stays until the authority
        // settlement below (spec 28 §4.4).
        const submittedRouteGeneration = this.requireMeshNode(meshName).observePeerRoute?.(
          target.rid
        ).generation;
        try {
          for (const record of boundaryBatch) {
            await this.submitControlFrame(meshName, target.rid, record.frame, 'relay');
          }
          try {
            await this.submitControlFrame(meshName, target.rid, cutoverFrame, 'cutover');
          } finally {
            // S1 is the one-way submit terminal (host relocation §8).
            if (interruption?.startedAt !== undefined) {
              this.recordRelocationInterruption(
                meshName,
                primary.allocation.objectKind,
                interruption.executionMode,
                interruption.startedAt
              );
            }
          }
        } catch (error) {
          if (!durableRequestCanReplay(error)) throw error;
          this.diagnostic('warn', '[zlink.runtime.relocation.cutover_submit_failed]', {
            detail: { relayAuthorityId },
            error
          });
        }
        window = this.beginSourceCutoverWindow(
          meshName,
          target.rid,
          relayAuthorityId,
          [...boundaryBatch.map((value) => value.frame), cutoverFrame],
          submittedRouteGeneration,
          limits
        );
      } catch (error) {
        failure = { error };
      }
      try {
        for (;;) {
          const settled = settlement === undefined;
          settlement ??= await this.settleSourceAuthority(
            captured.envelope,
            primary,
            targetFence,
            () => controlDeadlineAtMs,
            window,
            relocationMetric,
            !relayReadyAccepted
          );
          if (settlement !== 'source') break;
          const released = await this.releaseSourceAuthority(
            captured.envelope,
            primary,
            async () => {
              if (
                actorJoinProfile !== undefined &&
                settled &&
                actorJoinProfile.completionRequested &&
                actorJoinProfile.sourcePreservedNotified !== true
              ) {
                const preserveFailureKind =
                  !relayReadyAccepted && failure !== undefined
                    ? classifyPreReadyUnknownActorJoinFailure(failure.error)
                    : ZLinkFrameworkErrorKind.DeadlineExceeded;
                await notifySourcePreservedActorJoinFailure(
                  actorJoinProfile,
                  failure,
                  (level, message, details) => this.diagnostic(level, message, details),
                  preserveFailureKind
                );
              }
              // Source restoration is authorized: captured queue, timers and held records
              // return in their accepted order, and source dispatch reopens.
              try {
                await captured.abortSource((error) => {
                  failure ??= { error };
                });
              } catch (error) {
                throw failure === undefined ? error : failure.error;
              }
            }
          );
          if (released) {
            // Restoration without authority settlement did not confirm Preserve.
            if (!settled && failure !== undefined) throw failure.error;
            break;
          }
          settlement = undefined;
        }
        this.completeSourceRelocationMetric(relocationMetric, settlement);
      } catch (error) {
        failure = { error };
        throw error;
      } finally {
        try {
          if (window !== undefined) this.closeSourceCutoverWindow(relayAuthorityId, window);
        } catch (error) {
          throw failure === undefined ? error : failure.error;
        }
      }
      relocationDebug(
        'coordinator.authority_settled',
        {
          aggregateId: captured.envelope.aggregateId,
          settlement
        },
        this.options.diagnosticLease?.()
      );
      if (settlement === 'source') {
        if (failure !== undefined) throw failure.error;
        throw new Error(
          `Relocation '${relayAuthorityId}' ended by the source Preserve fence; the source kept the authority.`
        );
      }
      if (settlement === 'lost') {
        // Expired owner: dispatch and Store changes stop for good and every
        // pending request without a terminal gets one Unavailable.
        const unavailable = createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          `Relocation '${relayAuthorityId}' source authority ended (source owner lease expired, authority Missing without a confirmed target commit, or owner changed).`,
          true
        );
        let cause: unknown = unavailable;
        try {
          await captured.discardSource(unavailable);
        } catch (cleanupError) {
          // The authority is gone whether or not the local cleanup succeeds.
          cause = new AggregateError([unavailable, cleanupError], unavailable.message);
        }
        throw new ServiceRelocationAuthorityError(unavailable.message, { cause });
      }
      for (const session of sessions) session.prepared.setReplayResults([]);
      await captured.commitSource(settlement.followAuthorities);
      if (failure !== undefined) throw failure.error;
    } catch (error) {
      if (
        error instanceof ServiceRelocationAuthorityUnsettledAtStopError ||
        (this.disposed &&
          (error instanceof ServiceRelocationRuntimeStoppedError ||
            (error instanceof ZLinkBackendResultError &&
              error.result ===
                (error.operation === 'request'
                  ? RequestResult.Terminated
                  : SubmitResult.Terminated))))
      )
        this.completeSourceRelocationMetric(relocationMetric, undefined, true);
      if (settlement === undefined || typeof settlement === 'string') throw error;
      // Target commit is confirmed; later source cleanup failures cannot move
      // the authority back (spec 28 §10).
      throw new ServiceRelocationPostCommitError(
        { id: `${captured.envelope.aggregateId}:${captured.envelope.aggregateGeneration}` },
        error
      );
    } finally {
      this.completeSourceRelocationMetric(relocationMetric);
      combinedRestoreSignal?.dispose();
    }
  }

  private completeSourceRelocationMetric(
    metric: ZLinkRelocationMetricOperation | undefined,
    settlement?: SourceAuthorityCommit | 'source' | 'lost',
    sourceStopped = false
  ): void {
    metric?.complete(
      settlement === 'source'
        ? 'aborted'
        : settlement === 'lost'
          ? 'failed'
          : settlement !== undefined
            ? 'completed'
            : sourceStopped
              ? 'shutdown'
              : 'failed'
    );
  }

  startSourceRelocationMetric(
    meshName: string,
    objectKind: 'actor' | 'user_spot' | 'instance_spot',
    policy: 'recreate' | 'snapshot',
    actorId?: string
  ): ZLinkRelocationMetricOperation | undefined {
    const flow = objectKind === 'actor' ? this.options.messageFlow?.() : undefined;
    const flowContext = flow?.flowCreationEnabled() === true ? currentFlowContext() : undefined;
    const traceTerminal = (outcome: string): void => {
      if (flow === undefined || flowContext === undefined) return;
      const result =
        outcome === 'completed' ? 'succeeded' : outcome === 'shutdown' ? 'shutdown' : 'failed';
      flowIfEnabled(flow, ZLinkMessageFlowOutcome.Completed, result, flowContext.flowId)?.trace({
        outcome: ZLinkMessageFlowOutcome.Completed,
        result,
        surface: ZLinkDispatchErrorSurface.ActorRelocation,
        messageKind: ZLinkDispatchMessageKind.Control,
        meshName,
        actorId,
        flowId: flowContext.flowId,
        flowOrigin: flowContext.flowOrigin,
        errorMessage: result === 'failed' ? `source_relocation_${outcome}` : undefined
      });
    };
    const metric = this.options.metrics?.startRelocation(
      meshName,
      objectKind,
      policy,
      traceTerminal
    );
    if (metric !== undefined) return metric;
    if (flow === undefined || flowContext === undefined) return undefined;

    let completed = false;
    return {
      recordBytes: (): void => {},
      complete: (outcome: string): void => {
        if (completed) return;
        completed = true;
        traceTerminal(outcome);
      }
    };
  }

  /**
   * @internal
   * Streams the payload chunks of one stage under the effective in-flight budgets.
   */
  async sendRelocationStateChunks(
    meshName: string,
    target: ZLinkMeshNodeDescriptor,
    identity: {
      readonly relocation: ServiceWireOperationId;
      readonly targetAttemptGeneration: bigint;
      readonly coordinator: ServiceWireRelocationCoordinatorFence;
      readonly object: ServiceWireRelocationObject;
    },
    encoded: Buffer,
    plan: ReturnType<typeof planRelocationChunks>,
    signal?: AbortSignal
  ): Promise<void> {
    for (let ordinal = 0; ordinal < plan.chunkCount; ordinal += 1) {
      const chunkData = relocationChunkAt(encoded, plan, ordinal);
      const releases = await this.acquireRelocationBudget(
        String(target.rid),
        chunkData.byteLength,
        signal
      );
      try {
        signal?.throwIfAborted();
        await this.sendControlOneWay(meshName, target.rid, {
          kind: 'state',
          relocation: identity.relocation,
          targetAttemptGeneration: identity.targetAttemptGeneration,
          coordinator: identity.coordinator,
          senderRole: 'source',
          object: identity.object,
          chunkOrdinal: ordinal,
          chunkData
        });
      } finally {
        for (const release of releases) release();
      }
    }
  }

  /**
   * Phase 1 in-flight accounting: the charge covers the submit window of one
   * chunk under min(configured, conservative) budgets per peer and per node.
   */
  private async acquireRelocationBudget(
    targetRid: string,
    bytes: number,
    signal?: AbortSignal
  ): Promise<ReadonlyArray<() => void>> {
    const releases: Array<() => void> = [];
    const nodeBudget = this.requireNodePayloadBudget();
    const peerBudget = this.requirePeerPayloadBudget(targetRid);
    releases.push(await nodeBudget.acquire(bytes, signal));
    try {
      releases.push(await peerBudget.acquire(bytes, signal));
    } catch (error) {
      for (const release of releases) release();
      throw error;
    }
    return releases;
  }

  /** Pre-seal admission wait — a full budget delays the next unit before seal. */
  async waitForRelocationBudgetHeadroom(targetRid: string, signal?: AbortSignal): Promise<void> {
    await this.requireNodePayloadBudget().waitForHeadroom(signal);
    await this.requirePeerPayloadBudget(targetRid).waitForHeadroom(signal);
  }

  private requireNodePayloadBudget(): ZLinkRelocationInFlightBudget {
    this.nodePayloadBudget ??= new ZLinkRelocationInFlightBudget(
      effectiveRelocationBudgetBytes(
        this.relocationLimits().relocationNodeInFlightPayloadBudgetBytes
      )
    );
    return this.nodePayloadBudget;
  }

  private requirePeerPayloadBudget(targetRid: string): ZLinkRelocationInFlightBudget {
    let budget = this.peerPayloadBudgets.get(targetRid);
    if (budget === undefined) {
      budget = new ZLinkRelocationInFlightBudget(
        effectiveRelocationBudgetBytes(this.relocationLimits().relocationInFlightPayloadBudgetBytes)
      );
      this.peerPayloadBudgets.set(targetRid, budget);
    }
    return budget;
  }

  /**
   * Starts the source cutover window after the cutover submit terminal. The
   * boundary batch and cutover copies live in framework memory (not charged
   * to the in-flight budget) until the authority settlement closes the
   * window. S4 — the Message Follow route removal point — closes the unit for
   * SafeToShutdown.
   */
  private beginSourceCutoverWindow(
    meshName: string,
    targetNodeRid: RoutingId,
    relocationKey: string,
    frames: readonly (Uint8Array | readonly Uint8Array[])[],
    submittedRouteGeneration: bigint | undefined,
    limits: ReturnType<ZLinkHostServiceRelocationRuntime['relocationLimits']>
  ): SourceCutoverWindow {
    const submittedAt = performance.now();
    const window: SourceCutoverWindow = {
      meshName,
      targetNodeRid,
      frames,
      submittedRouteGeneration,
      cutoverSubmittedAtMs: submittedAt,
      windowClosed: false,
      followExpired: false
    };
    const wasQuiescent = this.isSafeToShutdown();
    this.sourceCutoverWindows.set(relocationKey, window);
    if (wasQuiescent) this.options.sourceQuiescenceChanged?.();
    window.followTimer = scheduleDeadline(() => {
      window.followExpired = true;
      // S1→S4 route convergence: the span the source must keep its Message
      // Follow route (spec 30 §7.1).
      this.options.metrics?.duration(
        METRIC_NAMES.RelocationRouteConvergence,
        Math.max(0, performance.now() - submittedAt) / MILLISECONDS_PER_SECOND,
        { mesh_name: meshName }
      );
      this.releaseSourceCutoverWindow(relocationKey, window);
    }, limits.messageFollowDurationMs);
    window.followTimer.unref();
    return window;
  }

  /** The authority settlement ended: the retained batch copy is released. */
  private closeSourceCutoverWindow(relocationKey: string, window: SourceCutoverWindow): void {
    window.windowClosed = true;
    window.frames = undefined;
    this.releaseSourceCutoverWindow(relocationKey, window);
  }

  private releaseSourceCutoverWindow(relocationKey: string, window: SourceCutoverWindow): void {
    if (
      window.windowClosed &&
      window.followExpired &&
      this.sourceCutoverWindows.get(relocationKey) === window
    ) {
      this.sourceCutoverWindows.delete(relocationKey);
      if (this.isSafeToShutdown()) this.options.sourceQuiescenceChanged?.();
    }
  }

  /** Relocation flow §4.4: replay the whole batch on a different ready route. */
  async resendSourceCutover(window: SourceCutoverWindow): Promise<void> {
    const frames = window.frames;
    if (frames === undefined) return;
    const route = this.requireMeshNode(window.meshName).observePeerRoute?.(window.targetNodeRid);
    if (route?.ready !== true || route.generation === window.submittedRouteGeneration) return;
    window.submittedRouteGeneration = route.generation;
    try {
      for (const frame of frames) {
        await this.submitControlFrame(
          window.meshName,
          window.targetNodeRid,
          frame,
          'cutover retransmission'
        );
      }
    } catch (error) {
      if (!durableRequestCanReplay(error)) throw error;
    }
  }

  /**
   * The one source authority settlement after request creation (Location runtime
   * §6.1·§10, spec 28 §4.4). It reads the Store until the target commit or
   * the Restore deadline or host shutdown (host relocation §14). It then runs
   * the source Preserve fence: a CAS on the StoreVersion expected by target NewOwner
   * excludes a late target commit. `target`: the
   * target committed. `source`: Preserve fenced the target out while the
   * source owner lease was valid. `lost`: the source owner lease ended first
   * or authority fails the same-object, advanced-generation fence. A Missing authority is
   * `target` once the matching actorLeft (29) of an Actor Join arrives, and `lost` without it at
   * the Restore deadline or source lease expiry, or at once when no 29 can match.
   * A deleted or later owner has no Follow snapshot (Location runtime §10). An uncertain
   * Store or lease result keeps the work retained and repeats the same decision.
   */
  async settleSourceAuthority(
    envelope: ServiceRelocationEnvelope,
    primary: ZLinkAuthoritySnapshot,
    target: ServiceWireRelocationTarget,
    restoreDeadlineAtMs: () => number,
    window: SourceCutoverWindow | undefined,
    relocationMetric?: ZLinkRelocationMetricOperation,
    preserveImmediately = false
  ): Promise<SourceAuthorityCommit | 'source' | 'lost'> {
    return await this.untilStopDeadline((activeStopDeadline) =>
      this.runSourceSettlement(
        envelope,
        primary,
        target,
        restoreDeadlineAtMs,
        window,
        activeStopDeadline,
        relocationMetric,
        preserveImmediately
      )
    );
  }

  /**
   * Runs source authority work until the host's single stop deadline (host relocation §14), which
   * cancels its Store calls and ends it unsettled.
   */
  private async untilStopDeadline<T>(
    work: (activeStopDeadline: () => AbortSignal) => Promise<T>
  ): Promise<T> {
    let stopDeadline: AbortSignal | undefined = this.options.shutdownDeadline?.();
    const settlementController = new AbortController();
    const abortSettlementAtDeadline = () => {
      stopDeadline ??= this.options.shutdownDeadline?.();
      if (stopDeadline === undefined) return;
      if (stopDeadline.aborted) settlementController.abort(stopDeadline.reason);
      else stopDeadline.addEventListener('abort', onStopDeadlineAborted, { once: true });
    };
    const onStopDeadlineAborted = () => {
      settlementController.abort(stopDeadline?.reason);
    };
    const shutdownRequested = this.options.shutdownRequested?.();
    if (stopDeadline !== undefined || shutdownRequested?.aborted === true)
      abortSettlementAtDeadline();
    else if (shutdownRequested !== undefined)
      shutdownRequested.addEventListener('abort', abortSettlementAtDeadline, { once: true });
    // Store work submitted before shutdown also carries the settlement signal;
    // the host's single stop deadline is linked to it for host relocation §14.
    const activeStopDeadline = () => {
      stopDeadline ??= this.options.shutdownDeadline?.();
      stopDeadline?.throwIfAborted();
      return settlementController.signal;
    };
    try {
      return await work(activeStopDeadline);
    } catch (error) {
      // Settle only after the submitted Store call ended: cancelled or completed.
      if (stopDeadline?.aborted === true)
        throw new ServiceRelocationAuthorityUnsettledAtStopError(stopDeadline.reason);
      throw error;
    } finally {
      shutdownRequested?.removeEventListener('abort', abortSettlementAtDeadline);
      stopDeadline?.removeEventListener('abort', onStopDeadlineAborted);
    }
  }

  private async runSourceSettlement(
    envelope: ServiceRelocationEnvelope,
    primary: ZLinkAuthoritySnapshot,
    target: ServiceWireRelocationTarget,
    restoreDeadlineAtMs: () => number,
    window: SourceCutoverWindow | undefined,
    activeStopDeadline: () => AbortSignal | undefined,
    relocationMetric: ZLinkRelocationMetricOperation | undefined,
    preserveImmediately: boolean
  ): Promise<SourceAuthorityCommit | 'source' | 'lost'> {
    const owner = { ownerId: primary.ownerId, leaseGeneration: primary.ownerLeaseGeneration };
    const store = this.requireLocationStore();
    // An unreadable lease is an uncertain result, not an expiry.
    const leaseExpired = () =>
      this.exactSourceLeaseExpired(owner, activeStopDeadline(), store).catch((error: unknown) => {
        if (!isIndeterminateLocationStoreFailure(error)) throw error;
        return false;
      });
    const joinProfile = this.sourceActorJoinProfiles.get(envelope.aggregateId);
    let missingObservedAtMs: number | undefined;
    let leaseExpiresAtMs: number | undefined;
    for (;;) {
      // A deleted authority never returns to this attempt; a later row is another object.
      const observed =
        missingObservedAtMs !== undefined
          ? undefined
          : await this.readSourceSettlement(
              store,
              envelope,
              primary,
              target,
              activeStopDeadline
            ).catch((error: unknown) => {
              if (!isIndeterminateLocationStoreFailure(error)) throw error;
              return undefined;
            });
      activeStopDeadline();
      if (observed?.kind === 'target') return observed;
      if (observed?.kind === 'other') return 'lost';
      if (observed?.kind === 'missing') {
        if (joinProfile?.sourceMembership === undefined) return 'lost';
        missingObservedAtMs = performance.now();
      }
      if (missingObservedAtMs !== undefined && joinProfile !== undefined) {
        const readStartedAtMs = performance.now();
        await store.readOwnerLease(owner.ownerId, activeStopDeadline()).then(
          (lease) => {
            if (
              lease.kind === 'missing' ||
              lease.token.ownerId !== owner.ownerId ||
              lease.token.leaseGeneration !== owner.leaseGeneration ||
              lease.leaseExpiresAt.getTime() <= lease.storeNow.getTime()
            ) {
              leaseExpiresAtMs = -Infinity;
            } else {
              leaseExpiresAtMs =
                readStartedAtMs + (lease.leaseExpiresAt.getTime() - lease.storeNow.getTime());
            }
          },
          (error: unknown) => {
            if (!isIndeterminateLocationStoreFailure(error)) throw error;
          }
        );
        activeStopDeadline();
        // Sample time before the notice so a timely notice cannot lose to check ordering.
        const now = performance.now();
        const evidenceDeadlineMs = Math.min(restoreDeadlineAtMs(), leaseExpiresAtMs ?? Infinity);
        const arrivedAtMs = joinProfile.targetLeaveArrivedAtMs;
        if (
          arrivedAtMs !== undefined &&
          (arrivedAtMs <= missingObservedAtMs || arrivedAtMs < evidenceDeadlineMs)
        )
          return { kind: 'target', followAuthorities: new Map() };
        if (now >= evidenceDeadlineMs) return 'lost';
      }
      // Host shutdown requested (host relocation §14) or the Restore deadline authorizes the
      // Preserve fence. Relocation flow §9 also starts Preserve immediately before cutover
      // when PREPARE has no matching terminal. A bare runtime stop authorizes it only once
      // the cutover reached the target, which may commit; an uncertain PREPARE with no
      // cutover ends as stopped.
      const preserve =
        (!this.disposed && preserveImmediately) ||
        performance.now() >= restoreDeadlineAtMs() ||
        this.options.shutdownRequested?.().aborted === true ||
        (this.disposed && window !== undefined);
      if (preserve && observed?.kind === 'source') {
        if (await leaseExpired()) return 'lost';
        const { payload, relocation, aggregateMarker } = observed.current;
        // The Preserve ends the relocation in the same write. A row that a prepared aggregate
        // holds leaves its relocation record to the Store, which aborts both together.
        const abortsRelocation =
          relocation?.relocationId === envelope.aggregateId && aggregateMarker === undefined;
        const publication = this.codec.read(payload);
        const preserved = await this.writeOwnedAuthority(
          { value: primaryKey(envelope) } as ZLinkAuthorityKey,
          observed.current.storeVersion,
          {
            kind: 'put',
            generationTransition: 'preserve',
            ...(abortsRelocation && { relocation: { ...relocation, phase: 'aborted' as const } }),
            payload:
              publication === undefined ? payload : this.codec.clear(payload, publication.reference)
          },
          activeStopDeadline()
        ).catch((error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error)) throw error;
          return undefined;
        });
        activeStopDeadline();
        if (preserved?.kind === 'stored') {
          const key = decodeAuthorityKey({ value: primaryKey(envelope) } as ZLinkAuthorityKey);
          if (preserved.allocation.objectKind !== 'actor') {
            const node = this.requireMeshNode(preserved.allocation.descriptor.meshName);
            publishOwnedSpotRoutes(node, key.globalId, preserved);
          }
          return 'source';
        }
      }
      if (this.disposed) {
        this.completeSourceRelocationMetric(relocationMetric, undefined, true);
        throw new ServiceRelocationRuntimeStoppedError();
      }
      if (!preserve && missingObservedAtMs === undefined && window !== undefined)
        await this.resendSourceCutover(window);
      // The caller awaits this settlement, so the retry timer keeps the loop alive.
      await delay(RELOCATION_AUTHORITY_POLL_INTERVAL_MS, undefined, {
        signal: activeStopDeadline()
      });
    }
  }

  private async readSourceSettlement(
    store: ZLinkLocationStore,
    envelope: ServiceRelocationEnvelope,
    primary: ZLinkAuthoritySnapshot,
    target: ServiceWireRelocationTarget,
    activeStopDeadline: () => AbortSignal | undefined
  ): Promise<
    | SourceAuthorityCommit
    | { readonly kind: 'source'; readonly current: ZLinkAuthoritySnapshot }
    | { readonly kind: 'missing' | 'other' }
  > {
    const primaryAuthorityKey = primaryKey(envelope);
    let committed = 0;
    const followAuthorities = new Map<string, ZLinkAuthoritySnapshot>();
    let primaryCurrent: ZLinkAuthoritySnapshot | undefined;
    for (const participant of envelope.participants) {
      const current = await store.readAuthority(
        { value: participant.key } as ZLinkAuthorityKey,
        activeStopDeadline()
      );
      if (current.kind !== 'snapshot') return { kind: 'missing' };
      if (
        current.objectGeneration === participant.objectGeneration &&
        current.authorityOwnerGeneration > participant.authorityOwnerGeneration &&
        // Location runtime §6: an owner is the (OwnerId, OwnerLeaseGeneration) pair;
        // a restarted node keeps its OwnerId under a new lease generation.
        (current.ownerId !== primary.ownerId ||
          current.ownerLeaseGeneration !== primary.ownerLeaseGeneration)
      ) {
        committed += 1;
        // Location runtime §10: only the observed first target can receive Follow.
        if (
          current.ownerId === target.ownerId &&
          current.ownerLeaseGeneration === target.ownerLeaseGeneration
        )
          followAuthorities.set(participant.key, current);
      }
      if (participant.key === primaryAuthorityKey) primaryCurrent = current;
    }
    if (committed === envelope.participants.length) return { kind: 'target', followAuthorities };
    if (primaryCurrent !== undefined && isSourceOwner(primaryCurrent, primary)) {
      return { kind: 'source', current: primaryCurrent };
    }
    return { kind: 'other' };
  }

  /**
   * True when every relocation this source started reached its Message
   * Follow route removal point (S4) and its cutover retransmission window
   * ended — both source-local events (spec 30 §11).
   */
  isSafeToShutdown(): boolean {
    return this.sourceCutoverWindows.size === 0;
  }

  /**
   * Restores the source while it still owns the row with this relocation aborted. False when the
   * row has another owner or its state is not confirmed: the caller settles the authority again.
   */
  async releaseSourceAuthority(
    envelope: ServiceRelocationEnvelope,
    primary: ZLinkAuthoritySnapshot,
    restoreSource: () => Promise<void>
  ): Promise<boolean> {
    const key = primaryKey(envelope);
    const participant = envelope.participants.find((entry) => entry.key === key)!;
    const clearAbortedProgress = await this.untilStopDeadline(async (activeStopDeadline) => {
      try {
        const current = await requireAuthority(
          this.requireLocationStore(),
          { value: key } as ZLinkAuthorityKey,
          activeStopDeadline()
        );
        if (!isSourceOwner(current, primary)) return undefined;
        const clear = await this.markSourceAuthorityAborted(
          participant,
          current,
          {
            aggregateId: { value: envelope.aggregateId } as ZLinkAggregateId,
            aggregateGeneration: envelope.aggregateGeneration
          },
          true,
          activeStopDeadline()
        );
        activeStopDeadline();
        return clear;
      } catch (error) {
        if (!isIndeterminateLocationStoreFailure(error)) throw error;
        // The next settlement can end without waiting, so an unconfirmed row rests here.
        await delay(RELOCATION_AUTHORITY_POLL_INTERVAL_MS, undefined, {
          signal: activeStopDeadline()
        });
        return undefined;
      }
    });
    if (clearAbortedProgress === undefined) return false;
    await restoreSource();
    await clearAbortedProgress();
    return true;
  }

  private async markSourceAuthorityAborted(
    participant: CleanupParticipant,
    current: ZLinkAuthoritySnapshot,
    inventoryFence: ZLinkAggregateFence,
    markAborted = true,
    signal?: AbortSignal
  ): Promise<() => Promise<void>> {
    if (markAborted) {
      await this.releaseParticipantAuthority(participant, current, signal, 'aborted');
    }
    return async () => {
      const latest = await this.requireLocationStore().readAuthority({
        value: participant.key
      } as ZLinkAuthorityKey);
      if (
        latest.kind === 'snapshot' &&
        latest.relocation?.relocationId === inventoryFence.aggregateId.value &&
        isSourceOwner(latest, current)
      ) {
        await this.releaseParticipantAuthority(participant, latest);
      }
      await this.clearAggregateInventory(inventoryFence);
    };
  }

  async releaseParticipantAuthorities(
    envelope: ServiceRelocationEnvelope,
    primaryKey: string,
    signal?: AbortSignal
  ): Promise<void> {
    for (const participant of envelope.participants) {
      if (participant.key === primaryKey) continue;
      const key = { value: participant.key } as ZLinkAuthorityKey;
      const current = await requireAuthority(this.requireLocationStore(), key, signal);
      await this.releaseParticipantAuthority(participant, current, signal);
    }
  }

  /** Writes an authority this host owns and records the stored result for lease recovery. */
  private async writeOwnedAuthority(
    ...write: Parameters<ZLinkLocationStore['compareExchangeAuthority']>
  ): ReturnType<ZLinkLocationStore['compareExchangeAuthority']> {
    return await (this.options.writeAuthority?.(...write) ??
      this.requireLocationStore().compareExchangeAuthority(...write));
  }

  private async releaseParticipantAuthority(
    participant: CleanupParticipant,
    current: ZLinkAuthoritySnapshot,
    signal?: AbortSignal,
    phase?: 'aborted',
    committed?: ZLinkAggregateFence
  ): Promise<ZLinkAuthoritySnapshot> {
    const key = { value: participant.key } as ZLinkAuthorityKey;
    if (phase !== undefined) {
      if (current.relocation === undefined || current.relocation.phase === phase) return current;
      const progress = await this.writeOwnedAuthority(
        key,
        current.storeVersion,
        {
          kind: 'put',
          generationTransition: 'preserve',
          payload: current.payload,
          relocation: { ...current.relocation, phase }
        },
        signal
      );
      if (progress.kind !== 'stored') throw new Error('Relocation abort progress CAS failed.');
      return { ...progress, kind: 'snapshot' };
    }
    const publication = this.codec.read(current.payload);
    const clearPublication =
      publication !== undefined &&
      (committed === undefined ||
        (publication.aggregateId === committed.aggregateId.value &&
          publication.aggregateGeneration === committed.aggregateGeneration));
    if (publication === undefined && current.relocation === undefined) return current;
    const store = this.requireLocationStore();
    const relocationId = current.relocation?.relocationId;
    const cleared = await this.writeOwnedAuthority(
      key,
      current.storeVersion,
      {
        kind: 'put',
        generationTransition: 'preserve',
        relocation: null,
        payload: clearPublication
          ? this.codec.clear(current.payload, publication.reference)
          : current.payload
      },
      signal
    ).then(
      (result) => {
        if (result.kind !== 'stored') {
          throw new Error(`Participant '${participant.key}' recovery pointer release failed.`);
        }
        return { ...result, kind: 'snapshot' as const };
      },
      async (error: unknown) => {
        if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
        // Committed targets reconcile lost replies on the next lease renewal.
        if (committed !== undefined) throw error;
        // The release may be stored although its reply was lost.
        const readAuthority: ZLinkLocationStore['readAuthority'] = (...read) =>
          this.options.readBackAuthority?.(...read) ?? store.readAuthority(...read);
        const observed = await requireAuthority({ readAuthority }, key, signal);
        if (
          observed.relocation?.relocationId === relocationId &&
          this.codec.read(observed.payload)?.reference === publication?.reference
        )
          throw error;
        return observed;
      }
    );
    if (participant.objectKind === 'actor') {
      this.options.observeActorAuthorityVersion?.(
        decodeAuthorityKey(key).globalId,
        cleared.storeVersion.value
      );
    }
    return cleared;
  }

  private async awaitTargetCleanup(
    stagingId: string,
    previous: LocalStage | TargetPrepareOperation,
    request: ServiceMaintenanceRelocationPrepare,
    signal: AbortSignal,
    claim: (previous?: TargetRelocationReservation) => void
  ): Promise<void> {
    const { deadlineUnixMs } = request;
    throwIfOperationExpired(signal, deadlineUnixMs);
    const remaining = Number(deadlineUnixMs - BigInt(Date.now()));
    const timeout = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DeadlineExceeded,
      'Relocation source operation deadline exceeded waiting for target cleanup.'
    );

    const deadline = new AbortController();
    const timer = scheduleDeadline(() => deadline.abort(timeout), remaining);
    const waiting = combineAbortSignals([signal, deadline.signal]);
    try {
      // A failed Prepare rolls its hidden objects back before its promise rejects.
      // The successor must validate its own inventory after either outcome.
      const cleanup: Promise<unknown> =
        'promise' in previous
          ? Promise.allSettled([previous.promise])
          : this.settlePreviousTarget(stagingId, previous, waiting.signal, request, claim);
      await raceAbort(cleanup, waiting.signal);
      throwIfOperationExpired(signal, deadlineUnixMs);
    } finally {
      timer.cancel();
      waiting.dispose();
    }
  }

  private async settlePreviousTarget(
    stagingId: string,
    stage: LocalStage,
    signal: AbortSignal,
    request: ServiceMaintenanceRelocationPrepare,
    claim: (previous?: TargetRelocationReservation) => void
  ): Promise<void> {
    const before = stage.offer.prepare;
    if (
      before.relocation.high === request.relocation.high &&
      before.relocation.low === request.relocation.low
    ) {
      if (
        request.targetAttemptGeneration !== before.targetAttemptGeneration + 1n ||
        !samePrepareIdentity(stage.offer.prepareFingerprint, request)
      ) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.AlreadyExists,
          'Relocation target attempt conflicts with its predecessor.'
        );
      }
      // A cutover already submitted on this lane owns its verification turn.
      let lane;
      do {
        lane = stage.lane;
        await lane;
        signal.throwIfAborted();
      } while (lane !== stage.lane);
      if (this.targetStages.get(stagingId) !== stage) return;
      if (
        stage.cutoverReceived ||
        stage.phase !== 'ready' ||
        stage.finalize !== undefined ||
        this.targetStageSealed(stage)
      ) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Relocation target attempt is closing.'
        );
      }
      claim(stage.offer.reservation);
      const cleanup = this.discardTargetStage(stagingId, stage, undefined, 'replace');
      this.trackTargetFinalize(stage, cleanup);
      await cleanup;
      return;
    }
    while (stage.terminal === undefined) {
      signal.throwIfAborted();
      if (this.targetStages.get(stagingId) !== stage) return;
      if (this.targetStageSealed(stage)) {
        this.trackTargetFinalize(stage, this.discardTargetStage(stagingId, stage));
        break;
      }
      // Only the exact source tenure and StoreVersion keep the previous CAS viable.
      // A later capture can replace either Preserve or the committed target record.
      const { prepared } = stage.offer.reservation;
      const primary = stage.staging.primaryAuthorityKey;
      const expected =
        'actor' in prepared
          ? prepared.actor.expected
          : prepared.plan.participants.find(({ key }) => key.value === primary.value)!.expected;
      const current = await this.requireLocationStore()
        .readAuthority(primary, signal)
        .catch((error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          return undefined;
        });
      signal.throwIfAborted();
      if (stage.finalize !== undefined) break;
      if (
        current !== undefined &&
        (current.kind !== 'snapshot' || !isExactSourceAuthority(current, expected))
      ) {
        // The old attempt reconciles its own target generation and payload in
        // readAggregateForCommitRetry. The waiting Prepare never decides publication.
        void this.beginTargetFinalize(
          stage.offer.reservation.plan.targetDescriptor.meshName,
          stagingId,
          stage
        ).catch((error) =>
          this.diagnostic('error', '[zlink.runtime.relocation.location_update_failed]', { error })
        );
        break;
      }
      await waitForRelocationRetry(RELOCATION_AUTHORITY_RETRY_DELAY_MS, signal);
    }
    await stage.terminal;
    if (this.targetStages.get(stagingId) === stage) {
      const error = new Error('Previous relocation target cleanup left staging in place.');
      this.diagnostic('error', '[zlink.runtime.relocation.target_cleanup_failed]', {
        detail: { stagingId },
        error
      });
      throw error;
    }
  }

  /** Restores the hidden object and its saved-work prefix before Ready. */
  async handlePrepareControl(
    meshName: string,
    stagingId: string,
    request: ServiceMaintenanceRelocationPrepare,
    sourceNodeRid: RoutingId,
    signal?: AbortSignal,
    receivedAtMs = performance.now()
  ): Promise<ServiceMaintenanceRelocationReady> {
    // Host relocation flow 05: a sealed target refuses a new PREPARE before any
    // staging. The typed ShuttingDown reaches the source as relocationFailed.
    if (this.relocationStopping()) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.ShuttingDown,
        'Relocation target admission is sealed for shutdown.'
      );
    }
    (signal ?? this.targetPreparationStop.signal).throwIfAborted();
    const targetStatus = this.requireMeshNode(meshName).status();
    const targetOwner = this.options.currentOwner();
    const targetDescriptor = this.options.localDescriptor?.(meshName);
    if (
      targetOwner === undefined ||
      !routingIdsEqual(targetStatus.routingId, request.target.nodeRid) ||
      targetStatus.lifecycleGeneration !== request.target.nodeGeneration ||
      targetOwner.ownerId !== request.target.ownerId ||
      targetOwner.leaseGeneration !== request.target.ownerLeaseGeneration ||
      (targetDescriptor !== undefined &&
        targetDescriptor.applicationVersion !== request.applicationVersion)
    ) {
      throw new Error('Relocation prepare target fence does not match the target owner.');
    }
    const fingerprint = stringifyWire(request);
    const pendingAssembly = this.targetAssemblies.get(stagingId);
    if (pendingAssembly === undefined) {
      throw new Error(`Relocation '${stagingId}' has no matching payload assembly.`);
    }
    const manager = this.options.spotManager();
    const handoffId =
      request.object.kind === 'actor'
        ? serviceRelocationIdFromWire(request.relocation)?.replaceAll('-', '')
        : undefined;
    const admission =
      handoffId === undefined ? undefined : manager?.formalRemoteActorAdmissions.get(handoffId);
    let releaseJoinAdmission: (() => void) | undefined;
    let materialized:
      (Pick<LocalStage, 'owner' | 'staging'> & { readonly target: LocalTargetPort }) | undefined;
    let reservation: TargetRelocationReservation | undefined;
    let releaseActivation: () => void = () => undefined;
    const prepareSignal = combineAbortSignals(
      signal === undefined
        ? [this.targetPreparationStop.signal]
        : [signal, this.targetPreparationStop.signal]
    );
    signal = prepareSignal.signal;
    try {
      if (handoffId !== undefined && admission !== undefined && request.object.kind === 'actor') {
        const prepared = admission.admission;
        if (
          prepared.actorId !== request.object.actorId ||
          prepared.actorRef.objectGeneration !== request.object.objectGeneration ||
          prepared.actorRef.meshName !== meshName ||
          prepared.sourceActorNodeRid === undefined ||
          !routingIdsEqual(prepared.sourceActorNodeRid, sourceNodeRid) ||
          !routingIdsEqual(request.coordinator.nodeRid, sourceNodeRid) ||
          request.coordinator.nodeGeneration !== request.sourceNodeGeneration
        ) {
          throw new ServiceRelocationDataLostError(
            'Relocation Prepare does not match the Actor Join admission.'
          );
        }
        const remainingMs = Number(request.deadlineUnixMs - BigInt(Date.now()));
        const assemblyDeadline = () =>
          new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            'Relocation source operation deadline exceeded during payload assembly.'
          );
        // Claim in the receiving turn, before awaiting any state chunks.
        releaseJoinAdmission = manager!.beginActorJoinRelocation(
          meshName,
          prepared.spotId,
          handoffId,
          receivedAtMs,
          {
            remainingMs: Math.max(1, remainingMs),
            expire: () => pendingAssembly.assembly.fail(assemblyDeadline())
          }
        );
        if (remainingMs <= 0) throw assemblyDeadline();
      }

      let envelope: ServiceRelocationEnvelope;
      try {
        envelope = await raceAbort(pendingAssembly.assembly.payload(), signal);
      } catch (error) {
        signal.throwIfAborted();
        if (this.disposed || error instanceof ZLinkFrameworkException) throw error;
        throw new ServiceRelocationDataLostError(
          error instanceof Error ? error.message : String(error)
        );
      }
      // Aggregate inventory generation and Restore attempt are independent (§8.3).
      const recovery = canonicalActorJoinRecovery(envelope.participants);
      if (
        recovery?.request.handoffId !==
          (releaseJoinAdmission === undefined ? undefined : handoffId) ||
        (handoffId !== undefined &&
          admission !== undefined &&
          (admission.state !== 'restoring' ||
            manager?.formalRemoteActorAdmissions.get(handoffId) !== admission))
      ) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Actor Join recovery has no admission claimed by this Restore attempt.'
        );
      }
      let inventory: Awaited<
        ReturnType<ZLinkHostServiceRelocationRuntime['resolveTargetParticipantInventory']>
      >;
      // Re-read the sealed inventory after each terminal. Publication can change the
      // source, and different members of an aggregate can overlap different attempts.
      for (;;) {
        inventory = await this.resolveTargetParticipantInventory(
          meshName,
          request,
          envelope,
          signal
        );
        const { participants } = inventory.envelope;
        const previous =
          [...this.targetStages].find(
            ([id, stage]) =>
              id !== stagingId && participants.some(({ key }) => stage.staging.hidden.has(key))
          ) ??
          [...this.targetPrepareOperations].find(
            ([id, operation]) =>
              id !== stagingId &&
              operation.participants !== undefined &&
              operation.participants.some(({ key }) =>
                participants.some((participant) => participant.key === key)
              )
          );
        const claim = (previous?: TargetRelocationReservation) => {
          // Keep the previous Actor fence until the next Prepare owns a stored version.
          if (previous !== undefined && 'actor' in previous.prepared) reservation = previous;
          const operation = this.targetPrepareOperations.get(stagingId);
          if (operation !== undefined) operation.participants = participants;
        };
        if (previous === undefined) {
          claim();
          break;
        }
        await this.awaitTargetCleanup(previous[0], previous[1], request, signal, claim);
      }
      const inventoryEnvelope = attachCanonicalBoundSessions(inventory.envelope, request, meshName);
      validatePrepareEnvelope(request, inventoryEnvelope);
      releaseActivation =
        (await this.options.activationAdmission?.acquire(meshName, signal)) ?? (() => undefined);
      // Restore deferred Join completion into the source authority's relocation
      // slot before reserving the target's authority fence.
      materialized = await this.materializeTargetEnvelope(meshName, inventoryEnvelope, signal, {
        ownerId: request.coordinator.ownerId,
        nodeRid: sourceNodeRid,
        nodeGeneration: request.coordinator.nodeGeneration
      });
      await materialized.owner.restoreSavedWork(materialized.staging, signal);
      for (const participant of inventoryEnvelope.participants) {
        const binding = participant.sessionBinding;
        if (binding === undefined) continue;
        const peerRid = decodeRoutingId(
          '',
          Buffer.from(binding.sessionOwnerNodeRid).toString('hex')
        );
        const node = this.requireMeshNode(meshName);
        if (routingIdsEqual(node.status().routingId, peerRid)) continue;
        if (node.isPeerRouteReady?.(peerRid, binding.sessionOwnerNodeGeneration) !== true) {
          // Subscribe before requesting reconciliation so a synchronous admission cannot be lost.
          const wait = node.waitForPeerRoute;
          if (wait === undefined) throw new Error('Mesh peer route observation is unavailable.');
          const ready = wait.call(
            node,
            peerRid,
            binding.sessionOwnerNodeGeneration,
            request.deadlineUnixMs,
            signal
          );
          void this.options
            .requestPeerReconcile?.(meshName, String(peerRid))
            .catch((error) =>
              this.diagnostic(
                'error',
                '[zlink.runtime.relocation.session_route_reconcile_failed]',
                { error }
              )
            );
          try {
            await ready;
          } catch (error) {
            if (error instanceof OperationTimeoutError) {
              throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                'Relocation source operation deadline exceeded waiting for Session owner route.'
              );
            }
            throw error;
          }
        }
      }
      if (request.deadlineUnixMs <= BigInt(Date.now())) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.DeadlineExceeded,
          'Relocation source operation deadline exceeded before relay-ready.'
        );
      }
      signal.throwIfAborted();
      reservation = await this.reserveTargetForPrepare(
        meshName,
        request,
        inventoryEnvelope,
        inventory.entries,
        inventory.digest,
        signal
      );
      const offer: TargetRelocationOffer = {
        prepare: request,
        prepareFingerprint: fingerprint,
        authenticatedSourceNodeRid: sourceNodeRid,
        envelope: inventoryEnvelope,
        reservation
      };
      const stage: LocalStage = {
        offer,
        ...materialized,
        phase: 'ready',
        lane: Promise.resolve(),
        cutoverReceived: false,
        boundaryRelay: [],
        releaseActivation,
        releaseJoinAdmission: releaseJoinAdmission ?? (() => undefined)
      };
      this.targetStages.set(stagingId, stage);
    } catch (error) {
      this.targetAssemblies.delete(stagingId);
      releaseJoinAdmission?.();
      releaseActivation();
      if (reservation !== undefined) {
        if ('actor' in reservation.prepared) this.releaseUnpublishedReservation(reservation);
        else await this.abortTargetReservation(reservation, signal).catch(() => undefined);
      }
      if (materialized !== undefined) {
        await materialized.owner.abort(materialized.staging).catch(() => undefined);
      }
      throw error;
    } finally {
      prepareSignal.dispose();
    }
    return relocationReady(request);
  }

  /**
   * The cutover wait of a Ready stage (spec 28 §4.4) is a Warning only: it
   * records `cutover_timeout` and never submits the target CAS or opens
   * dispatch. From then on the target settlement reads the Location Store so
   * a source Preserve fence or a lost target lease ends the staging; only a
   * verified cutover lets that settlement submit the CAS.
   */
  private armTargetCutoverFallback(meshName: string, stagingId: string): void {
    const stage = this.targetStages.get(stagingId);
    if (stage === undefined || stage.fallback !== undefined || stage.finalize !== undefined) return;
    stage.fallback = scheduleDeadline(() => {
      if (stage.finalize !== undefined) return;
      this.diagnostic('warn', '[zlink.runtime.relocation.cutover_timeout]', {
        detail: { stagingId }
      });
      this.options.metrics?.count(METRIC_NAMES.RelocationCutoverTimeout, 1, {
        mesh_name: meshName
      });
      void this.beginTargetFinalize(meshName, stagingId, stage).catch((error) =>
        this.diagnostic('error', '[zlink.runtime.relocation.location_update_failed]', { error })
      );
    }, this.relocationLimits().relocationCutoverWaitTimeoutMs);
    stage.fallback.unref();
  }

  private async handleOneWayControl(
    meshName: string,
    request: ServiceMaintenanceRelocationData | ServiceMaintenanceRelocationCutover,
    sourceNodeRid: RoutingId | null,
    signal?: AbortSignal
  ): Promise<void> {
    if (request.senderRole !== 'source' || sourceNodeRid === null) {
      throw new Error('Relocation one-way control has no exact source peer.');
    }
    const stagingId = relocationStagingId(request);
    const stage = this.targetStages.get(stagingId);
    if (stage === undefined) {
      if (this.disposed || this.terminalTargets.get(stagingId) !== undefined) {
        if (request.kind === 'cutover') {
          this.diagnostic('warn', '[zlink.runtime.relocation.late_cutover]', {
            detail: { stagingId }
          });
        }
        return;
      }
      throw new Error(`Relocation staging '${stagingId}' is missing.`);
    }
    validateTargetOneWayControl(stage, request, sourceNodeRid);
    stage.lane = stage.lane.then(() => {
      // A verified cutover closes the boundary batch. A later record or cutover
      // is a duplicate retransmission and never changes the staged batch.
      if (stage.cutoverReceived || (stage.phase !== 'ready' && stage.phase !== 'finalizing')) {
        if (request.kind === 'cutover') {
          this.diagnostic('warn', '[zlink.runtime.relocation.late_cutover]', {
            detail: { stagingId }
          });
        }
        return;
      }
      if (request.kind === 'data') {
        return this.stageBoundaryRelay(stage, request);
      }
      if (this.targetStageSealed(stage)) return;
      this.reconcileBoundaryRelay(stage, request, stagingId);
      stage.cutoverReceived = true;
      // The settlement reports a failure and discards the staging.
      return this.openTargetIngress(stage, signal).catch(() => undefined);
    });
    await stage.lane;
    if (request.kind === 'data') return;
    // A settlement started by the cutover wait Warning is still reading the
    // Store; it submits the CAS on its next round now that cutover verified.
    if (stage.finalize !== undefined) return;
    if (stage.fallback !== undefined) stage.fallback.cancel();
    // A one-way cutover starts the existing attempt; the control receiver must
    // remain available for the request-result ACKs that complete that attempt.
    void this.beginTargetFinalize(meshName, stagingId, stage, signal).catch((error) =>
      this.diagnostic('error', '[zlink.runtime.relocation.location_update_failed]', { error })
    );
  }

  /** Validates one boundary relay record and buffers it until cutover applies it. */
  private async stageBoundaryRelay(
    stage: LocalStage,
    request: ServiceMaintenanceRelocationData
  ): Promise<void> {
    this.validateRelocationData(stage, request);
    stage.boundaryRelay.push(request);
  }

  /** Spec 28 §4.4, §4.6: inherited messages take their places before direct ingress opens. */
  private openTargetIngress(stage: LocalStage, signal?: AbortSignal): Promise<void> {
    return (stage.ingress ??= (async () => {
      for (const relay of stage.boundaryRelay.splice(0)) {
        await this.applyRelocationData(stage, relay, signal);
      }
      for (const hidden of stage.staging.hidden.values()) {
        if (hidden.actor === undefined) hidden.openIngress?.();
      }
    })());
  }

  /**
   * Compares the cutover confirmation values against the staged boundary
   * relay. A retransmitted batch replaces a partially received span as a
   * whole (the retransmission always resends the entire batch, so the exact
   * span is the staged suffix of `boundaryRecordCount` records).
   */
  reconcileBoundaryRelay(
    stage: LocalStage,
    request: ServiceMaintenanceRelocationCutover,
    stagingId: string
  ): void {
    if (request.boundaryRecordCount > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error('Relocation cutover boundary record count is out of range.');
    }
    const expectedCount = Number(request.boundaryRecordCount);
    const staged = stage.boundaryRelay;
    // The batch is the last `boundaryRecordCount` records: the source sends
    // the whole batch right before this cutover on the ordered connection,
    // so a retransmission replaces an earlier partial span as a whole.
    const batchStart = staged.length - expectedCount;
    if (
      batchStart >= 0 &&
      computeBoundaryChecksum(
        staged.slice(batchStart).map(({ frozenRecord }) => frozenRecord.recordBytes!)
      ) === request.boundaryChecksumCrc32c
    ) {
      staged.splice(0, batchStart);
      return;
    }
    // Spec 28 §4.4 — on an ordered connection this comparison always holds on
    // the normal path; a mismatch signals an implementation defect.
    throw new Error(
      `Relocation cutover boundary confirmation mismatch for '${stagingId}' ` +
        `(staged=${staged.length} declared=${expectedCount}).`
    );
  }

  beginTargetFinalize(
    meshName: string,
    stagingId: string,
    stage: LocalStage,
    signal?: AbortSignal
  ): Promise<void> {
    if (stage.finalize !== undefined) return stage.finalize;
    // Records staged before this point finish first. The settlement is not
    // put on the lane, so a cutover that arrives while it waits for the
    // authority result is still reconciled.
    const finalize = stage.lane.then(() =>
      this.finalizeTargetStage(meshName, stagingId, stage, signal)
    );
    this.trackTargetFinalize(stage, finalize);
    return finalize;
  }

  private trackTargetFinalize(stage: LocalStage, finalize: Promise<void>): void {
    stage.finalize = finalize;
    // Pre-commit cleanup settles the terminal signal; post-commit publication
    // failures must reach a successor Join.
    const terminal = finalize.then(undefined, (error: unknown) => {
      if (error instanceof ServiceRelocationPostCommitError) throw error;
    });
    stage.terminal = terminal;
    void terminal.catch(() => undefined);
  }

  async finalizeTargetStage(
    meshName: string,
    stagingId: string,
    stage: LocalStage,
    signal?: AbortSignal,
    confirmed?: ZLinkAuthoritySnapshot
  ): Promise<void> {
    if (stage.phase !== 'ready') return;
    stage.phase = 'finalizing';
    let authorityCommitted = false;
    let authority: ZLinkAuthoritySnapshot | undefined;
    try {
      authority =
        confirmed ?? (await this.commitTargetReservation(stage, stage.offer.reservation, signal));
      if (authority === undefined) {
        // The seal owner may have ended staging while a Store read was pending.
        if ((stage as LocalStage).phase === 'failed') return;
        return this.discardTargetStage(stagingId, stage, signal);
      }
      authorityCommitted = true;
      let publication = authority;
      const primary = stage.staging.hidden.get(stage.staging.primaryAuthorityKey.value);
      const beforeJoinCompletion =
        primary?.actor !== undefined &&
        !primary.replayPackets.some((packet) => packet.returnResponse);
      // Replay follows admission even when a Join completion still waits for cleanup.
      let startReplay!: () => void;
      let cancelReplay!: (error: unknown) => void;
      const dispatchOpened = new Promise<void>((resolve, reject) => {
        startReplay = resolve;
        cancelReplay = reject;
      });
      void dispatchOpened.catch(() => undefined);
      let firstCleanupAttempted!: () => void;
      const firstAttempt = new Promise<void>((resolve) => {
        firstCleanupAttempted = resolve;
      });
      const reportFailure = this.publicationFailureReporter(meshName, { stagingId });
      const normalizePublication = async () => {
        const cleanup = this.publicationCleanupSignal();
        try {
          if (stage.committedRows === undefined) {
            publication = await this.targetProgress(stage, publication, 'cleaning', cleanup.signal);
            publication = await this.targetProgress(
              stage,
              publication,
              'completed',
              cleanup.signal
            );
          }
          publication = await this.clearTargetRelocationPublication(
            stage,
            publication,
            cleanup.signal,
            {
              firstCleanupAttempted,
              dispatchOpened,
              beforeJoinCompletion,
              reportFailure
            },
            meshName
          );
        } catch (error) {
          reportFailure(error, cleanup.signal);
        } finally {
          firstCleanupAttempted();
          cleanup.dispose();
        }
      };
      let normalization: Promise<void> | undefined;
      let replayCompletion = Promise.resolve();
      const activation = (async () => {
        stage.releaseActivation();
        const resumeStartedAt = performance.now();
        const openDispatch = async (): Promise<void> => {
          if (stage.phase === 'open') return;
          stage.phase = 'open';
          await stage.owner.openAdmission(stage.staging, signal);
          startReplay();
          // S2→S3: owner confirmation to application dispatch opening.
          this.options.metrics?.duration(
            METRIC_NAMES.RelocationTargetResume,
            Math.max(0, performance.now() - resumeStartedAt) / MILLISECONDS_PER_SECOND,
            { mesh_name: meshName }
          );
        };
        stage.phase = 'committed';
        stage.outcome?.settle(true);
        // Aggregate markers block phase writes. Members need the committed Spot route before publish.
        if (!beforeJoinCompletion && stage.committedRows !== undefined) {
          normalization = normalizePublication();
          await firstAttempt;
        }
        publication = await this.targetProgress(stage, publication, 'activating', signal);
        const spotReplayAuthority = publication;
        for (const [index, participant] of stage.staging.envelope.participants.entries()) {
          const hidden = stage.staging.hidden.get(participant.key);
          if (
            hidden === undefined ||
            hidden.actor !== undefined ||
            hidden.replayPackets.length === 0
          )
            continue;
          hidden.onReplayResult = async (
            record,
            sequence,
            [terminalResult, failureCode, payload]
          ) => {
            if (record.replyRouteId === undefined) return;
            await this.publishReplayReply(meshName, stage, participant.key, record.source, {
              relocation: relocationWireId(stage.staging.envelope.aggregateId),
              targetAttemptGeneration: stage.offer.prepare.targetAttemptGeneration,
              coordinator: this.targetReplyRelayCoordinator(meshName, stage, spotReplayAuthority),
              operation: record.operationId,
              replyRouteId: record.replyRouteId,
              participantId: BigInt(index + 1),
              sequence,
              terminalResult,
              failureCode,
              ...(payload === undefined
                ? {}
                : {
                    payload: {
                      packetName: payload.packetName,
                      contentType: payload.contentType,
                      bytes: payload.payload
                    }
                  })
            });
          };
        }
        const publishSignal = combineAbortSignals(
          signal === undefined
            ? [this.targetPublicationStop.signal]
            : [signal, this.targetPublicationStop.signal]
        );
        try {
          await stage.owner.publish(stage.staging, publication, publishSignal.signal);
        } finally {
          publishSignal.dispose();
        }
        publication = await this.targetProgress(stage, publication, 'activated', signal);
        const replayAuthority = publication;
        for (const [index, participant] of stage.staging.envelope.participants.entries()) {
          const hidden = stage.staging.hidden.get(participant.key);
          if (hidden?.actor === undefined) continue;
          // Replay starts with dispatch opening; finalization runs alongside it (#5378 §4.6).
          hidden.replayStart = dispatchOpened;
          hidden.onReplayResult = async (packet, result) => {
            if (!packet.returnResponse || packet.source === undefined) return;
            await this.relayTerminalReply(
              meshName,
              stage,
              this.targetReplyRelayCoordinator(meshName, stage, replayAuthority),
              BigInt(index + 1),
              packet,
              result
            );
          };
        }
        replayCompletion = stage.owner.normalize(stage.staging, publication, signal);
        // Observe early rejection while activation still owns the replay start.
        void replayCompletion.catch(() => undefined);
        await this.publishSessionRoutes(stage.staging);
        await this.finalizeActorJoinProfiles(
          meshName,
          stage,
          publication,
          signal,
          beforeJoinCompletion
            ? async () => {
                normalization = normalizePublication();
                await firstAttempt;
              }
            : undefined
        );
        await openDispatch();
      })().finally(() => stage.releaseJoinAdmission());
      await activation.catch((error: unknown) => {
        cancelReplay(error);
        throw error;
      });
      await (normalization ?? normalizePublication());
      this.terminalTargets.remember(stagingId, {
        fingerprint: stage.offer.prepareFingerprint,
        discarded: false
      });
      this.targetStages.delete(stagingId);
      this.targetAssemblies.delete(stagingId);
      // The FIFO still owns the prefix. A late failure cannot cancel a successor's ingress.
      void replayCompletion.catch((error) =>
        this.diagnostic('error', '[zlink.runtime.relocation.replay_failed]', {
          detail: { stagingId },
          error
        })
      );
    } catch (error) {
      this.targetAssemblies.delete(stagingId);
      if (!authorityCommitted) {
        if ((stage as LocalStage).phase !== 'failed') await this.abortTargetStage(stagingId, stage);
        throw error;
      }
      this.terminalTargets.remember(stagingId, {
        fingerprint: stage.offer.prepareFingerprint,
        discarded: false
      });
      this.targetStages.delete(stagingId);
      stage.phase = 'failed';
      for (const hidden of stage.staging.hidden.values()) hidden.cancelIngress?.(error);
      if (authority !== undefined) {
        throw new ServiceRelocationPostCommitError(stage.staging, error);
      }
      throw error;
    }
  }

  private validateRelocationData(
    stage: LocalStage,
    request: ServiceMaintenanceRelocationData
  ): void {
    if (request.object.kind === 'instanceSpot') {
      const route = request.frozenRecord.instanceSpot?.route;
      const source = stage.offer.prepare.coordinator;
      if (
        !sameRelocationObject(request.object, stage.offer.prepare.object) ||
        route === undefined ||
        !routingIdsEqual(route.targetNodeRid, source.nodeRid) ||
        route.targetNodeGeneration !== source.nodeGeneration ||
        route.ownerId !== source.ownerId ||
        route.leaseGeneration !== source.leaseGeneration
      ) {
        throw new Error('Relocation data does not target the prepared Instance Spot.');
      }
      return;
    }
    if (request.object.kind === 'userSpot') {
      // The staged Spot checks the record itself when the relay joins its queue.
      if (!sameRelocationObject(request.object, stage.offer.prepare.object)) {
        throw new Error('Relocation data does not target the prepared User Spot.');
      }
      return;
    }
    const frozen = request.frozenRecord;
    const target = frozen.target;
    const payload = frozen.applicationPayload;
    const preparedTarget = stage.offer.prepare.target;
    if (
      target?.kind !== 'actor' ||
      payload === undefined ||
      payload.packetName !== '__zlink.actor.handoff.accepted' ||
      target.actorId !== request.object.actorId ||
      target.generation !== request.object.objectGeneration ||
      target.targetNodeRid !== preparedTarget.nodeRid ||
      target.targetNodeGeneration !== preparedTarget.nodeGeneration ||
      target.authorityOwnerGeneration !== request.object.expectedAuthorityOwnerGeneration ||
      target.ownerLeaseGeneration !== preparedTarget.ownerLeaseGeneration
    ) {
      throw new Error('Relocation data does not target the exact temporary Actor queue.');
    }
    const key = encodeAuthorityKey('actor', request.object.actorId).value;
    const participant = stage.staging.envelope.participants.find((value) => value.key === key);
    if (
      participant === undefined ||
      participant.objectGeneration !== request.object.objectGeneration ||
      participant.authorityOwnerGeneration !== request.object.expectedAuthorityOwnerGeneration
    ) {
      throw new Error('Relocation data Actor is not part of the prepared unit.');
    }
  }

  private async applyRelocationData(
    stage: LocalStage,
    request: ServiceMaintenanceRelocationData,
    signal?: AbortSignal
  ): Promise<void> {
    const { object, frozenRecord } = request;
    const key =
      object.kind === 'actor'
        ? encodeAuthorityKey('actor', object.actorId)
        : encodeAuthorityKey(
            object.kind === 'userSpot' ? 'user_spot' : 'instance_spot',
            object.spotId
          );
    await stage.owner.replayRelayedMessage(
      stage.staging,
      key.value,
      {
        sequence: 0n,
        payload: frozenRecord
      },
      signal
    );
  }

  async finalizeActorJoinProfiles(
    meshName: string,
    stage: LocalStage,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal,
    beforeJoinCompletion?: () => Promise<void>
  ): Promise<void> {
    const manager = this.options.spotManager();
    if (manager === undefined) return;
    const { prepared } = stage.offer.reservation;
    const previousMembership =
      'actor' in prepared ? previousActorMembership(prepared.actor.expected) : undefined;
    const joinAdmissionId = actorJoinAdmissionIdentity(stage.staging.envelope);
    for (const hidden of stage.staging.hidden.values()) {
      if (hidden.actor === undefined) continue;
      const state = this.options.actorManager()?.getState(hidden.actor.context.actorId);
      const nativeRef = state?.nativeActorRef;
      if (nativeRef === undefined) {
        throw new Error(
          `Actor '${hidden.actor.context.actorId}' relocation target has no native identity.`
        );
      }
      const actorId = hidden.actor.context.actorId;
      this.activeActorJoinFinalizations.set(actorId, stage);
      try {
        await manager.finalizeActorJoinRelocation(
          meshName,
          joinAdmissionId,
          hidden.actor,
          toFrameworkActorRef(nativeRef, meshName),
          previousMembership === undefined
            ? undefined
            : (sourceNodeRid) =>
                this.submitActorJoinSourceLeave(meshName, sourceNodeRid, {
                  actorId: nativeRef.actorId,
                  actorObjectGeneration: nativeRef.generation,
                  ...previousMembership,
                  currentAuthorityOwnerGeneration: authority.authorityOwnerGeneration
                }),
          signal,
          beforeJoinCompletion
        );
      } finally {
        if (this.activeActorJoinFinalizations.get(actorId) === stage) {
          this.activeActorJoinFinalizations.delete(actorId);
        }
      }
    }
  }

  async submitActorJoinSourceLeave(
    meshName: string,
    sourceNodeRid: RoutingId,
    leave: ActorLeftRecord
  ): Promise<void> {
    const { actorId } = leave;
    try {
      const frame = encodeServiceRecord(actorRetireCommand, leave);
      const submitted = await this.sendInfrastructureControl(meshName, sourceNodeRid, frame);
      if (submitted !== SubmitResult.Ok) {
        this.diagnostic('warn', '[zlink.runtime.relocation.source_leave_submit_failed]', {
          detail: { actorId, submitted }
        });
      }
    } catch (error) {
      this.diagnostic('warn', '[zlink.runtime.relocation.source_leave_submit_failed]', {
        detail: { actorId },
        error
      });
    }
  }

  acceptActorJoinSourceLeave(
    meshName: string,
    sender: RoutingId,
    senderGeneration: bigint,
    leave: ActorLeftRecord
  ): boolean {
    const match = this.findActorJoinSourceLeave(
      meshName,
      sender,
      senderGeneration,
      leave.actorId,
      leave.actorObjectGeneration,
      leave
    );
    if (match !== undefined) {
      const [relocationId, profile] = match;
      if (
        profile.targetLeaveArrivedAtMs === undefined &&
        profile.sourceAuthorityOwnerGeneration !== undefined &&
        leave.currentAuthorityOwnerGeneration > profile.sourceAuthorityOwnerGeneration
      ) {
        profile.targetLeaveArrivedAtMs = performance.now();
        // Retirement retains this notice until this attempt's source settlement completes.
        void this.retireActorJoinSource(relocationId, profile);
        return true;
      }
    }
    this.diagnostic('info', '[zlink.runtime.relocation.source_leave_unmatched]', {
      detail: { meshName, actorId: leave.actorId, sender, senderGeneration }
    });
    return true;
  }

  private findActorJoinSourceLeave(
    meshName: string,
    sender: RoutingId,
    senderGeneration: bigint,
    actorId: string,
    actorObjectGeneration: bigint,
    membership: PreviousActorMembership
  ): [string, SourceActorJoinProfile] | undefined {
    for (const entry of this.sourceActorJoinProfiles) {
      const profile = entry[1];
      const previous = profile.sourceMembership;
      if (
        profile.state.meshName === meshName &&
        profile.sourceActorRef.actorId === actorId &&
        profile.sourceActorRef.generation === actorObjectGeneration &&
        routingIdsEqual(profile.targetNodeRid, sender) &&
        profile.targetNodeGeneration === senderGeneration &&
        previous?.previousMembershipSpotId === membership.previousMembershipSpotId &&
        previous.previousMembershipSpotObjectGeneration ===
          membership.previousMembershipSpotObjectGeneration
      ) {
        return entry;
      }
    }
    return undefined;
  }

  private async sendControlOneWay(
    meshName: string,
    targetNodeRid: RoutingId,
    request:
      | ServiceMaintenanceRelocationData
      | ServiceMaintenanceRelocationCutover
      | ServiceMaintenanceRelocationState
  ): Promise<void> {
    await this.submitControlFrame(
      meshName,
      targetNodeRid,
      encodeMaintenanceRelocationFrames(request),
      request.kind
    );
  }

  async submitControlFrame(
    meshName: string,
    targetNodeRid: RoutingId,
    frame: Uint8Array | readonly Uint8Array[],
    kind: string
  ): Promise<void> {
    const submitted = await this.sendInfrastructureControl(meshName, targetNodeRid, frame);
    if (submitted !== SubmitResult.Ok) {
      throw new ZLinkBackendResultError('submit', submitted, undefined, {
        cause: new Error(`Relocation ${kind} was not accepted by RouteMesh.`)
      });
    }
  }

  private publicationFailureReporter(meshName: string | undefined, detail: Record<string, string>) {
    let reported = false;
    return (error: unknown, signal?: AbortSignal, deadlineSignal?: AbortSignal): void => {
      const deadlineExpired = deadlineSignal?.aborted === true;
      if (
        reported ||
        this.options.cleanupLeaseUsable?.() === false ||
        (signal?.aborted === true && !deadlineExpired) ||
        (isAbortError(error) && !deadlineExpired)
      )
        return;
      reported = true;
      this.reportPublicationClearFailure(meshName, { detail, error });
    };
  }

  async clearTargetRelocationPublication(
    stage: LocalStage,
    primary: ZLinkAuthoritySnapshot,
    signal?: AbortSignal,
    activation?: {
      firstCleanupAttempted(): void;
      dispatchOpened: Promise<void>;
      beforeJoinCompletion: boolean;
      reportFailure?(error: unknown, signal?: AbortSignal, deadlineSignal?: AbortSignal): void;
    },
    meshName?: string
  ): Promise<ZLinkAuthoritySnapshot> {
    const store = this.requireLocationStore();
    const { envelope, primaryAuthorityKey } = stage.staging;
    const fence = {
      aggregateId: { value: envelope.aggregateId } as ZLinkAggregateId,
      aggregateGeneration: envelope.aggregateGeneration
    };
    const pending = stage.pendingCleanup ?? new Map<string, CleanupParticipant>();
    stage.pendingCleanup = pending;
    let cleared = primary;
    const reportFailure =
      activation?.reportFailure ??
      this.publicationFailureReporter(meshName, { aggregateId: envelope.aggregateId });
    const deferred = new Map<string, CleanupParticipant>();
    const cleanupSignal = signal ?? this.cleanupStop.signal;
    let batchSignal = cleanupSignal;
    let firstAttemptDeadlineSignal: AbortSignal | undefined;
    let firstAttemptSignal: AbortSignal | undefined;
    const release = async (
      participant: CleanupParticipant,
      attemptSignal: AbortSignal,
      normalizedAlready: boolean
    ): Promise<void> => {
      const key = { value: participant.key } as ZLinkAuthorityKey;
      const expected = stage.committedRows?.get(participant.key);
      try {
        if (this.cleanupStopped(stage, attemptSignal)) return;
        if (expected !== undefined && !normalizedAlready) {
          const normalized = await store.normalizeCommittedParticipant?.(
            fence,
            key,
            expected,
            attemptSignal
          );
          attemptSignal.throwIfAborted();
          if (normalized === false) {
            pending.delete(participant.key);
            return;
          }
          if (attemptSignal !== cleanupSignal && activation?.beforeJoinCompletion === false) {
            // Activation can advance the normalized row before dispatch opens.
            pending.delete(participant.key);
            deferred.set(participant.key, participant);
            return;
          }
        }
        let current: ZLinkAuthorityReadResult | undefined;
        if (expected !== undefined) {
          current = await this.advanceParticipant(stage, participant, 'completed', attemptSignal);
          if (current === undefined) {
            // An earlier release may have committed before its reply was lost.
            const observed = await store.readAuthority(key, attemptSignal);
            if (
              observed.kind === 'missing' ||
              !sameAuthorityOwner(observed, expected, expected) ||
              observed.relocation?.relocationId !== envelope.aggregateId
            ) {
              pending.delete(participant.key);
            }
            return;
          }
        } else {
          current =
            typeof store.readAuthority === 'function'
              ? await store.readAuthority(key, attemptSignal)
              : primary;
        }
        if (current.kind === 'missing') {
          pending.delete(participant.key);
          return;
        }
        if (this.cleanupStopped(stage, attemptSignal)) return;
        if (expected !== undefined) {
          if (!sameAuthorityOwner(current, expected, expected)) return;
          if (
            current.relocation === undefined ||
            current.relocation.relocationId !== envelope.aggregateId
          ) {
            return;
          }
          if (!hasReachedAuthorityRelocationPhase(current.relocation, 'completed')) {
            throw new Error('Relocation progress has not completed.');
          }
        }
        const result = await this.releaseParticipantAuthority(
          participant,
          current,
          attemptSignal,
          undefined,
          expected === undefined ? undefined : fence
        );
        attemptSignal.throwIfAborted();
        if (participant.key === primaryAuthorityKey.value) cleared = result;
        pending.delete(participant.key);
      } catch (error) {
        if (expected === undefined) throw error;
        reportFailure(
          error,
          attemptSignal,
          attemptSignal === firstAttemptSignal ? firstAttemptDeadlineSignal : undefined
        );
        // Retry on owner renewal with the original fence.
      } finally {
        if (!pending.has(participant.key) && !deferred.has(participant.key)) {
          stage.committedRows?.delete(participant.key);
        }
      }
    };
    const participants: readonly CleanupParticipant[] =
      envelope.participants.length === 0
        ? [{ key: primaryAuthorityKey.value, objectKind: primary.allocation.objectKind }]
        : envelope.participants;
    for (const participant of participants) pending.set(participant.key, participant);
    let finish!: () => void;
    let fail!: (error: unknown) => void;
    const completion = new Promise<void>((resolve, reject) => {
      finish = resolve;
      fail = reject;
    });
    const inFlight = new Set<string>();
    const queued = new Set<CleanupParticipant>();
    let firstDrained: (() => void) | undefined;
    const pump = (): void => {
      const stopped = this.cleanupStopped(stage, batchSignal);
      if (batchSignal === cleanupSignal && (stopped || pending.size === 0)) finish();
      if (!stopped) {
        for (const item of queued) {
          if (inFlight.size >= LOCATION_STORE_WRITE_CONCURRENCY) break;
          if (inFlight.has(item.key)) continue;
          queued.delete(item);
          inFlight.add(item.key);
          void release(item, batchSignal, deferred.delete(item.key))
            .catch(fail)
            .finally(() => {
              inFlight.delete(item.key);
              pump();
            });
        }
      }
      if (inFlight.size === 0) firstDrained?.();
    };
    const retry = (): void => {
      for (const item of pending.values()) {
        if (!inFlight.has(item.key)) queued.add(item);
      }
      pump();
    };
    cleanupSignal.addEventListener('abort', finish, { once: true });
    try {
      if (activation !== undefined && stage.committedRows !== undefined) {
        const deadline = new AbortController();
        const firstSignal = AbortSignal.any([cleanupSignal, deadline.signal]);
        firstAttemptSignal = firstSignal;
        firstAttemptDeadlineSignal = deadline.signal;
        const timer = setTimeout(() => {
          if (!cleanupSignal.aborted) deadline.abort();
        }, this.options.ownerLeaseRenewTimeoutMs ?? ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS);
        const attempts = new Promise<void>((resolve) => {
          firstDrained = resolve;
        });
        batchSignal = firstSignal;
        retry();
        try {
          await raceAbort(attempts, firstSignal);
        } catch (error) {
          if (!firstSignal.aborted) throw error;
        } finally {
          clearTimeout(timer);
          firstDrained = undefined;
          queued.clear();
        }
        activation.firstCleanupAttempted();
        await activation.dispatchOpened;
        for (const item of deferred.values()) pending.set(item.key, item);
        batchSignal = cleanupSignal;
        // Keep timed-out participants queued until their original Store calls return.
        const items = firstSignal.aborted ? pending.values() : deferred.values();
        for (const item of items) queued.add(item);
        pump();
      } else {
        retry();
      }
      this.pendingCleanup.add(retry);
      if (this.cleanupStopped(stage, cleanupSignal)) finish();
      await completion;
      if (!this.cleanupStopped(stage, signal)) {
        // Inventory reclamation does not hold the participant completion signal.
        const inventory = this.publicationCleanupSignal();
        void this.clearAggregateInventory(fence, inventory.signal).finally(inventory.dispose);
      }
    } finally {
      cleanupSignal.removeEventListener('abort', finish);
      this.pendingCleanup.delete(retry);
    }
    return cleared;
  }

  private publicationCleanupSignal(): ReturnType<typeof combineAbortSignals> {
    return combineAbortSignals(
      [
        this.cleanupStop.signal,
        this.targetPublicationStop.signal,
        this.options.shutdownRequested?.(),
        this.options.shutdownDeadline?.(),
        this.options.shutdownSignal?.()
      ].filter((item): item is AbortSignal => item !== undefined)
    );
  }

  private async clearAggregateInventory(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<void> {
    try {
      await this.requireLocationStore().deleteAggregateInventoryIfUnclaimed?.(fence, signal);
    } catch (error) {
      this.diagnostic('warn', '[zlink.runtime.relocation.inventory_cleanup_failed]', {
        detail: { relocationId: fence.aggregateId.value },
        error
      });
    }
  }

  private async handleReplyRelay(
    meshName: string,
    relay: ServiceMaintenanceReplyRelay,
    sourceNodeRid: RoutingId | null,
    signal?: AbortSignal
  ): Promise<{
    readonly terminal: Promise<ServiceMaintenanceReplyRelayAck['status']>;
    readonly requestSource: ServiceMaintenanceReplyRelayAck['requestSource'];
  }> {
    if (sourceNodeRid === null) {
      throw new Error('Relocation reply relay has no authenticated target node.');
    }
    await this.requireAdmittedPeer(meshName, sourceNodeRid, relay.coordinator, signal);
    const node = this.requireMeshNode(meshName);
    const localOwner = this.options.currentOwner();
    if (localOwner === undefined)
      throw new Error('Relocation requester owner lease is unavailable.');
    const localStatus = node.status();
    const requestSource: ServiceMaintenanceReplyRelayAck['requestSource'] = {
      ownerId: localOwner.ownerId,
      leaseGeneration: localOwner.leaseGeneration,
      nodeRid: localStatus.routingId,
      nodeGeneration: localStatus.lifecycleGeneration
    };
    const terminal = node.acceptRelocatedActorTerminal?.(relay.operation, relay.replyRouteId, {
      terminalResult: relay.terminalResult,
      failureCode: relay.failureCode,
      ...(relay.payload === undefined
        ? {}
        : {
            payload: {
              packetName: relay.payload.packetName,
              contentType: relay.payload.contentType,
              payload: Buffer.from(relay.payload.bytes)
            }
          })
    });
    let status: ServiceMaintenanceReplyRelayAck['status'] | Promise<'terminalReceived'>;
    if (terminal !== undefined) {
      status = terminal;
    } else {
      const accepted = this.options.actorTransfer.relayCanonicalMaintenanceTerminal(
        relay.operation.high.toString(16).padStart(16, '0') +
          relay.operation.low.toString(16).padStart(16, '0'),
        relay.replyRouteId.toString(),
        () => handoffResultFromRelay(relay),
        sourceNodeRid
      );
      if (accepted === 'notAcknowledged') {
        throw new Error('Canonical relocation reply relay collided with another source route.');
      }
      status = accepted;
    }
    return { terminal: Promise.resolve(status), requestSource };
  }

  private async sendReplyRelayAck(
    meshName: string,
    relay: ServiceMaintenanceReplyRelay,
    sourceNodeRid: RoutingId | null,
    status: ServiceMaintenanceReplyRelayAck['status'],
    requestSource: ServiceMaintenanceReplyRelayAck['requestSource']
  ): Promise<void> {
    if (sourceNodeRid === null) {
      throw new Error('Relocation reply relay has no authenticated target node.');
    }
    const ack: ServiceMaintenanceReplyRelayAck = {
      relocation: relay.relocation,
      coordinator: relay.coordinator,
      operation: relay.operation,
      replyRouteId: relay.replyRouteId,
      requestSource,
      status
    };
    if (
      (await this.sendInfrastructureControl(
        meshName,
        sourceNodeRid,
        encodeMaintenanceReplyRelayAck(ack)
      )) !== SubmitResult.Ok
    ) {
      throw new Error('Relocation reply relay ACK send was rejected.');
    }
  }

  async sendReplyRelay(
    meshName: string,
    ackTargetNodeRid: RoutingId,
    request: ServiceMaintenanceReplyRelay,
    expectedRequestSource: ServiceWireRequestSourceFence,
    signal?: AbortSignal,
    retainReply?: () => Promise<boolean>,
    admitted?: () => void,
    binding?: BoundSessionKey
  ): Promise<RelocationReplyDelivery | undefined> {
    const key = replyRelayPendingKey(ackTargetNodeRid, request);
    if (this.pendingReplyRelays.has(key)) {
      throw new Error(`Relocation reply relay ACK '${key}' is already pending.`);
    }
    return await new Promise<RelocationReplyDelivery | undefined>((resolve, reject) => {
      let unregister: (() => void) | undefined;
      let releaseReplay: (() => void) | undefined;
      let warnedTransientFailure = false;
      const finish = (action: () => void) => {
        unregister?.();
        unregister = undefined;
        releaseReplay?.();
        releaseReplay = undefined;
        const pending = this.pendingReplyRelays.get(key);
        if (pending?.timer !== undefined) clearTimeout(pending.timer);
        signal?.removeEventListener('abort', stop);
        this.pendingReplyRelays.delete(key);
        action();
      };
      const pending: PendingRelocationReplyRelay = {
        expectedRequestSource,
        resolve: (delivery) => finish(() => resolve(delivery)),
        reject: (error) => finish(() => reject(error))
      };
      const isAborted = (): boolean => signal?.aborted === true;
      let routeGeneration = 0;
      let activeSend: Promise<void> | undefined;
      const send = (): Promise<void> => {
        if (activeSend !== undefined) return activeSend;
        const generation = routeGeneration;
        activeSend = submit(generation).finally(() => {
          activeSend = undefined;
          // A replay queued behind an old route needs its own submission.
          if (generation !== routeGeneration) {
            if (pending.timer !== undefined) clearTimeout(pending.timer);
            if (releaseReplay !== undefined) void send();
          }
        });
        return activeSend;
      };
      const submit = async (generation: number): Promise<void> => {
        const fail = (error: unknown): void => {
          if (this.pendingReplyRelays.get(key) !== pending) {
            return;
          }
          if (isAborted() || this.disposed) {
            pending.reject(error);
            return;
          }
          this.diagnostic('error', '[zlink.runtime.relocation.delivery_failed]', {
            detail: { key },
            error
          });
          pending.resolve('alreadyTerminal');
        };
        const retry = (error: unknown): void => {
          if (this.pendingReplyRelays.get(key) !== pending) return;
          if (!warnedTransientFailure) {
            warnedTransientFailure = true;
            this.diagnostic('warn', '[zlink.runtime.relocation.delivery_retry]', {
              detail: { key },
              error
            });
          }
          pending.timer = setTimeout(() => void send(), REPLY_RELAY_RESEND_DELAY_MS);
        };
        const handleFailure = (error: unknown, retryable: boolean): void => {
          if (this.pendingReplyRelays.get(key) !== pending) return;
          if (isAborted() || this.disposed) fail(error);
          else if (retryable) retry(error);
          else fail(error);
        };
        if (this.pendingReplyRelays.get(key) !== pending) return;
        if (isAborted()) {
          pending.reject(signal?.reason);
          return;
        }
        try {
          if (retainReply !== undefined && !(await retainReply())) {
            pending.resolve(undefined);
            return;
          }
          if (await this.exactSourceLeaseExpired(expectedRequestSource, signal)) {
            pending.resolve('sourceLeaseExpired');
            return;
          }
        } catch (error) {
          handleFailure(error, isIndeterminateLocationStoreFailure(error, signal));
          return;
        }
        if (this.pendingReplyRelays.get(key) !== pending) return;
        const order =
          binding === undefined ? undefined : this.requireMeshNode(meshName).sessionOrder;
        if (binding !== undefined && unregister === undefined) {
          let replay = order?.replayBeforeSubmit(binding);
          while (replay !== undefined) {
            await replay;
            replay = order?.replayBeforeSubmit(binding);
            if (this.pendingReplyRelays.get(key) !== pending) return;
          }
        }
        // The route may have changed during the retained row or lease read.
        if (generation !== routeGeneration) return;
        // Reserve the first send before the transport can report route loss.
        if (binding !== undefined && unregister === undefined) {
          unregister = order?.retain(
            binding,
            key,
            () => {
              if (this.pendingReplyRelays.get(key) !== pending) return Promise.resolve();
              return new Promise<void>((release) => {
                releaseReplay = release;
                void send();
              });
            },
            () => {
              routeGeneration++;
              if (pending.timer !== undefined) clearTimeout(pending.timer);
              releaseReplay?.();
              releaseReplay = undefined;
            }
          );
        }
        try {
          const submitted = await this.sendInfrastructureControl(
            meshName,
            ackTargetNodeRid,
            encodeMaintenanceReplyRelay(request)
          );
          if (submitted === SubmitResult.Ok && this.pendingReplyRelays.get(key) === pending) {
            if (generation !== routeGeneration) return;
            admitted?.();
            releaseReplay?.();
            releaseReplay = undefined;
          }
        } catch (error) {
          if (generation !== routeGeneration) return;
          handleFailure(error, isTransientReplyRelayDeliveryFailure(error));
          return;
        }
        if (this.pendingReplyRelays.get(key) === pending) {
          pending.timer = setTimeout(() => void send(), REPLY_RELAY_RESEND_DELAY_MS);
        }
      };
      this.pendingReplyRelays.set(key, pending);
      const stop = () => pending.reject(signal?.reason);
      signal?.addEventListener('abort', stop, { once: true });
      void send();
    });
  }

  /** @internal */
  acceptReplyRelayAck(ack: ServiceMaintenanceReplyRelayAck, record: ReceiveRecord): void {
    const { sourceNodeRid, sourceNodeGeneration } = record;
    if (sourceNodeRid === null) return;
    const pending = this.pendingReplyRelays.get(replyRelayPendingKey(sourceNodeRid, ack));
    if (pending === undefined) return;
    if (
      !routingIdsEqual(sourceNodeRid, ack.requestSource.nodeRid) ||
      sourceNodeGeneration !== ack.requestSource.nodeGeneration ||
      !sameRequestSource(ack.requestSource, pending.expectedRequestSource)
    ) {
      throw new Error('Relocation reply relay ACK does not match its durable source fence.');
    }
    pending.resolve(ack.status);
  }

  private async requireAdmittedPeer(
    meshName: string,
    authenticatedRid: string,
    expected: ServiceWireRequestSourceFence | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    const descriptor = (await this.options.liveDescriptors(meshName, signal)).find(
      (value) => routingIdsEqual(value.rid, authenticatedRid) && value.state === 1
    );
    if (
      descriptor === undefined ||
      (expected !== undefined &&
        (descriptor.ownerId !== expected.ownerId ||
          descriptor.leaseGeneration !== expected.leaseGeneration ||
          !routingIdsEqual(descriptor.rid, expected.nodeRid) ||
          descriptor.lifecycleGeneration !== expected.nodeGeneration))
    ) {
      throw new Error('Relocation reply relay peer is not the exact admitted source fence.');
    }
  }

  targetReplyRelayCoordinator(
    meshName: string,
    stage: LocalStage,
    authority: ZLinkAuthoritySnapshot
  ): ServiceWireRelocationCoordinatorFence {
    const status = this.requireMeshNode(meshName).status();
    const owner = this.options.currentOwner();
    const target = stage.offer.prepare.target;
    if (
      owner === undefined ||
      owner.ownerId !== target.ownerId ||
      owner.leaseGeneration !== target.ownerLeaseGeneration ||
      !routingIdsEqual(status.routingId, target.nodeRid) ||
      status.lifecycleGeneration !== target.nodeGeneration
    ) {
      throw new Error('Relocation reply relay target coordinator fence is stale.');
    }
    return {
      ownerId: owner.ownerId,
      leaseGeneration: owner.leaseGeneration,
      nodeRid: status.routingId,
      nodeGeneration: status.lifecycleGeneration,
      expectedAuthorityStoreVersion: authority.storeVersion.value
    };
  }

  async relayTerminalReply(
    meshName: string,
    stage: LocalStage,
    coordinator: ServiceWireRelocationCoordinatorFence,
    participantId: bigint,
    packet: ZLinkActorHandoffPacket,
    result: ZLinkActorHandoffResult
  ): Promise<void> {
    if (!packet.returnResponse || packet.source === undefined) return;
    if (result.index !== packet.index) {
      throw new Error('Relocation request result changed after target dispatch.');
    }
    const completion: RelocationTerminalCompletion = {
      index: packet.index,
      operationId: packet.messageFollowContext.operationId,
      source: packet.source,
      result
    };
    const source = handoffSourceFence(packet.source);
    const reply = result.ok ? this.encodeTerminalReply(packet, result.response) : undefined;
    const relay = maintenanceReplyRelay(stage, coordinator, participantId, completion, reply);
    const participant = stage.staging.envelope.participants.find(
      (_value, index) => BigInt(index + 1) === participantId
    );
    if (participant === undefined) return relocationReplyDataLost('Reply participant is missing.');
    const bound = packet.messageFollowOrigin?.boundSession;
    const order = bound === undefined ? undefined : this.requireMeshNode(meshName).sessionOrder;
    if (bound === undefined || order === undefined) {
      await this.publishReplayReply(meshName, stage, participant.key, source, relay);
      return;
    }
    const binding = {
      ...bound,
      sessionOwnerNodeRid: source.nodeRid,
      sessionOwnerNodeGeneration: source.nodeGeneration
    };
    await order.publish(binding, (admitted) =>
      this.publishReplayReply(meshName, stage, participant.key, source, relay, admitted, binding)
    );
  }

  /** A reply that cannot be encoded becomes the error reply of an Actor that did not move. */
  private encodeTerminalReply(
    packet: ZLinkActorHandoffPacket,
    response: unknown
  ): readonly Buffer[] {
    const header = Buffer.from(packet.header, 'base64');
    const flowEnabled = this.options.flowCreationEnabled?.() ?? false;
    const encode = (
      kind: ZLinkStreamMessageKind.Response | ZLinkStreamMessageKind.Error,
      payload: unknown
    ) =>
      encodeActorReply(
        header,
        kind,
        payload,
        this.options.registration.messageSerializers,
        flowEnabled
      );
    try {
      return encode(ZLinkStreamMessageKind.Response, response);
    } catch (error) {
      const { name, correlationId, requestSeq, flowId, flowOrigin } = decodeStreamHeader(
        header,
        flowEnabled
      );
      this.options.dispatchErrors?.().report({
        surface: ZLinkDispatchErrorSurface.SpotActor,
        messageKind: ZLinkDispatchMessageKind.ActorRequest,
        reason: dispatchReasonFromError(error),
        action: ZLinkDispatchErrorAction.ReplyError,
        packetName: name,
        actorId: packet.fallbackActorRef?.actorId,
        correlationId: correlationId ?? requestSeq?.toString(),
        flowId,
        flowOrigin,
        error
      });
      return encode(ZLinkStreamMessageKind.Error, boundSessionErrorPayload(error));
    }
  }

  private async publishReplayReply(
    meshName: string,
    stage: LocalStage,
    objectKey: string,
    source: ServiceWireRequestSourceFence,
    relay: ServiceMaintenanceReplyRelay,
    admitted?: () => void,
    binding?: BoundSessionKey
  ): Promise<void> {
    const identity = relocationReplyIdentity(
      stage.staging.envelope.aggregateId,
      objectKey,
      source,
      relay.operation,
      relay.replyRouteId
    );
    const writer = {
      ownerId: relay.coordinator.ownerId,
      leaseGeneration: relay.coordinator.leaseGeneration
    };
    const store = this.requireLocationStore().relocationReplies;
    if (store === undefined)
      throw new Error('Relocation reply rows require an opaque Location Store.');
    const signal = this.options.shutdownSignal?.();
    const encode = (value: ServiceMaintenanceReplyRelay) =>
      encodeMultipartPayload(encodeMaintenanceReplyRelay(value)).toString('base64');
    const { payload: _payload, ...envelope } = relay;
    const pending = await store.complete(
      identity,
      writer,
      encode(relay),
      () =>
        encode({
          ...envelope,
          terminalResult: RequestResult.InternalError,
          failureCode: ServiceWireFrameworkErrorCode.requestFailed
        }),
      signal
    );
    if (pending === undefined) return;
    let stored: ServiceMaintenanceReplyRelay;
    try {
      stored = decodeMaintenanceReplyRelay(
        decodeMultipartParts(Buffer.from(pending.reply, 'base64'), (part) => part)
      );
    } catch (error) {
      if (!(error instanceof ServiceWireProtocolError)) throw error;
      return relocationReplyDataLost('Stored terminal reply cannot be decoded.', error);
    }
    if (
      !sameWireId(stored.relocation, relay.relocation) ||
      !sameWireId(stored.operation, relay.operation) ||
      stored.replyRouteId !== relay.replyRouteId ||
      stored.coordinator.ownerId !== writer.ownerId ||
      stored.coordinator.leaseGeneration !== writer.leaseGeneration
    ) {
      return relocationReplyDataLost('Stored terminal reply does not match its row.');
    }
    const delivery = await this.sendReplyRelay(
      meshName,
      source.nodeRid,
      stored,
      source,
      signal,
      () => store.retain(identity, writer, signal),
      admitted,
      binding
    );
    if (delivery !== undefined) await store.acknowledge(identity, writer, delivery, signal);
  }

  private async exactSourceLeaseExpired(
    source: Pick<ServiceWireRequestSourceFence, 'ownerId' | 'leaseGeneration'>,
    signal?: AbortSignal,
    store = this.requireLocationStore()
  ): Promise<boolean> {
    const lease = await store.readOwnerLease(source.ownerId, signal);
    return (
      lease.kind === 'missing' ||
      lease.token.ownerId !== source.ownerId ||
      lease.token.leaseGeneration !== source.leaseGeneration ||
      lease.leaseExpiresAt.getTime() <= lease.storeNow.getTime()
    );
  }

  async publishSessionRoutes(staging: ServiceObjectRelocationStaging<LocalHidden>): Promise<void> {
    for (const [key, hidden] of staging.hidden) {
      if (hidden.actor === undefined) continue;
      // The Session seal travels with the relocation envelope, not the Actor.
      // Decoding and structural fence errors remain outside the best-effort boundary.
      const carried = staging.envelope.participants.find((value) => value.key === key);
      const sealedSession =
        carried === undefined ? undefined : decodeActorSession(carried.boundSessionState);
      try {
        await this.options.actorTransfer.publishRoutedActorOwnership(hidden.actor, sealedSession);
      } catch (error) {
        if (error instanceof SessionRoutePreSendError) {
          throw error;
        }
        // Post-commit authority lookup/fence mismatch or command 44 send failure
        // does not roll back committed ownership or block callbacks and dispatch
        // opening: if the Session owner never receives command 44, it settles on
        // seal timeout while the target remains owner and opens dispatch.
        if (error instanceof SessionRouteAuthorityCheckError) {
          this.diagnostic(
            'warn',
            '[zlink.runtime.relocation.session_route_authority_check_failed]',
            {
              detail: { actorId: hidden.actor.context.actorId, key },
              error
            }
          );
          continue;
        }
        this.diagnostic('warn', '[zlink.runtime.relocation.session_route_submit_failed]', {
          detail: { actorId: hidden.actor.context.actorId, key },
          error
        });
      }
    }
  }

  async sendControl(
    meshName: string,
    targetNodeRid: RoutingId,
    request: ZLinkServiceRelocationControlRequest,
    signal?: AbortSignal,
    deadlineAtMs: number = performance.now() + RELOCATION_OPERATION_TIMEOUT_MS,
    onSubmitted?: (signal: AbortSignal) => Promise<void>
  ): Promise<ReturnType<typeof decodeServiceRelocationControlResponse>> {
    const key = controlAckKey(request);
    const frames = [encodeServiceRelocationControlRequest(request)];
    signal?.throwIfAborted();
    const remainingMs = Math.ceil(deadlineAtMs - performance.now());
    if (remainingMs <= 0) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        `Relocation control ACK '${key}' timed out.`,
        true
      );
    }
    const pending = this.options.requests.begin<
      ReturnType<typeof decodeServiceRelocationControlResponse>
    >(remainingMs, signal, undefined, deadlineAtMs);
    return this.options.requests.run(
      pending,
      (receiver) => {
        void this.requestInfrastructureControl(
          meshName,
          targetNodeRid,
          frames,
          remainingMs,
          signal,
          onSubmitted,
          pending,
          request.kind === 'prepare' ? request.target.nodeGeneration : undefined
        ).then(
          (reply) => receiver.operationCompleted(pending.id, reply, undefined),
          (error) => receiver.operationFailed(pending.id, error, undefined)
        );
      },
      (raw) => {
        const replyFrames = raw as readonly Uint8Array[];
        const response = decodeServiceRelocationControlResponse(replyFrames);
        if (response.kind === 'failed') {
          validateControlFailureResponse(request, response);
        } else {
          validateControlResponse(request, response);
        }
        return response;
      },
      (error) => error
    );
  }

  private async selectTarget(
    meshName: string,
    localRid: string,
    targetApplicationVersion?: bigint,
    requirements: readonly RelocationTargetRequirement[] = [],
    signal?: AbortSignal,
    /** The node that already took the PerActor Spot; its member Actors follow it. */
    requiredRid?: RoutingId
  ): Promise<ZLinkMeshNodeDescriptor> {
    const descriptors = await this.options.liveDescriptors(meshName, signal);
    const local =
      this.options.localDescriptor?.(meshName) ??
      descriptors.find((descriptor) => routingIdsEqual(descriptor.rid, localRid));
    const requiredVersion = targetApplicationVersion ?? local?.applicationVersion;
    const peers = this.requireMeshNode(meshName).peers();
    const candidates = descriptors
      .filter(
        (descriptor) =>
          !routingIdsEqual(descriptor.rid, localRid) &&
          (requiredRid === undefined || routingIdsEqual(descriptor.rid, requiredRid)) &&
          descriptor.state === ZLinkFrameworkRuntimeState.Serving &&
          descriptor.objectRole === ZLinkObjectRole.Server &&
          descriptor.placementWeight > 0 &&
          (requiredVersion === undefined || descriptor.applicationVersion === requiredVersion) &&
          (local?.maintenanceWave === undefined ||
            descriptor.maintenanceWave !== local.maintenanceWave) &&
          peers.some(
            (peer) =>
              peer.routingId !== null &&
              routingIdsEqual(peer.routingId, descriptor.rid) &&
              peer.lifecycleGeneration === descriptor.lifecycleGeneration &&
              peer.state === MeshPeerRuntimeState.Serving
          ) &&
          relocationTargetSupports(descriptor, requirements)
      )
      .sort((left, right) => String(left.rid).localeCompare(String(right.rid)));
    const target = selectWeightedRelocationTarget(candidates);
    if (target === undefined) {
      // Spec 15 §"Failed.Kind": no compatible target node is Unavailable, the
      // same classification the session-seal control path uses for a target
      // it cannot reach.
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RelocationTargetUnavailable,
        `RouteMesh '${meshName}' has no relocation target.`,
        true
      );
    }
    return target;
  }

  private async readTargetParticipantAuthorities(
    prepare: ServiceMaintenanceRelocationPrepare,
    envelope: ServiceRelocationEnvelope,
    signal?: AbortSignal
  ): Promise<ReadonlyMap<string, ZLinkAuthoritySnapshot>> {
    const authorities = new Map<string, ZLinkAuthoritySnapshot>();
    const primary = primaryKey(envelope);
    const store = this.requireLocationStore();
    for (const participant of envelope.participants) {
      const current = await requireAuthority(
        store,
        { value: participant.key } as ZLinkAuthorityKey,
        signal
      );
      const recorded = this.requireTargetParticipantAuthority(
        prepare,
        envelope,
        primary,
        participant,
        current
      );
      if (participant.key === primary && recorded !== undefined && recorded.phase !== 'captured') {
        throw new Error(
          `Relocation participant '${participant.key}' authority changed before reservation.`
        );
      }
      authorities.set(participant.key, current);
    }
    return authorities;
  }

  private requireTargetParticipantAuthority(
    prepare: ServiceMaintenanceRelocationPrepare,
    envelope: ServiceRelocationEnvelope,
    primary: string,
    participant: ServiceRelocationEnvelope['participants'][number],
    current: ZLinkAuthoritySnapshot
  ) {
    const root = participant.key === primary;
    const coordinator = prepare.coordinator;
    const coordinatorNodeRid = root ? encodeRoutingIdStorageHex(coordinator.nodeRid) : undefined;
    const slot =
      root && current.relocation === undefined ? this.codec.read(current.payload) : undefined;
    const recorded =
      current.relocation ??
      (slot !== undefined
        ? {
            relocationId: slot.aggregateId,
            phase: slot.phase === RELOCATION_CAPTURED_PHASE ? 'captured' : undefined,
            source: {
              ownerId: slot.sourceOwnerId,
              ownerLeaseGeneration: slot.sourceOwnerLeaseGeneration,
              nodeRid: encodeRoutingIdStorageHex(slot.sourceNodeRid),
              nodeGeneration: slot.sourceNodeGeneration
            },
            coordinator: {
              ownerId: slot.coordinatorOwnerId,
              ownerLeaseGeneration: slot.coordinatorLeaseGeneration,
              nodeRid: encodeRoutingIdStorageHex(slot.coordinatorNodeRid),
              nodeGeneration: slot.coordinatorNodeGeneration,
              expectedStoreVersion: slot.coordinatorExpectedStoreVersion
            }
          }
        : undefined);
    if (
      current.objectGeneration !== participant.objectGeneration ||
      current.authorityOwnerGeneration !== participant.authorityOwnerGeneration ||
      current.allocation.objectKind !== participant.objectKind ||
      current.allocation.stableType !== participant.stableType ||
      current.allocation.state !== 'active' ||
      current.ownerId !== coordinator.ownerId ||
      current.ownerLeaseGeneration !== coordinator.leaseGeneration ||
      !routingIdsEqual(current.allocation.descriptor.rid, coordinator.nodeRid) ||
      current.allocation.descriptorLifecycleGeneration !== coordinator.nodeGeneration ||
      (root &&
        (recorded === undefined
          ? current.storeVersion.value !== coordinator.expectedAuthorityStoreVersion
          : recorded.relocationId !== envelope.aggregateId ||
            (slot !== undefined && slot.aggregateGeneration !== envelope.aggregateGeneration) ||
            recorded.source.ownerId !== coordinator.ownerId ||
            recorded.source.ownerLeaseGeneration !== coordinator.leaseGeneration ||
            recorded.source.nodeRid !== coordinatorNodeRid ||
            recorded.source.nodeGeneration !== coordinator.nodeGeneration ||
            recorded.coordinator.ownerId !== coordinator.ownerId ||
            recorded.coordinator.ownerLeaseGeneration !== coordinator.leaseGeneration ||
            recorded.coordinator.nodeRid !== coordinatorNodeRid ||
            recorded.coordinator.nodeGeneration !== coordinator.nodeGeneration ||
            recorded.coordinator.expectedStoreVersion !==
              coordinator.expectedAuthorityStoreVersion))
    ) {
      throw new Error(
        `Relocation participant '${participant.key}' authority changed before reservation.`
      );
    }
    return recorded;
  }

  async reserveTargetForPrepare(
    meshName: string,
    prepare: ServiceMaintenanceRelocationPrepare,
    envelope: ServiceRelocationEnvelope,
    entries: TargetRelocationInventory,
    digest: string,
    signal?: AbortSignal
  ): Promise<TargetRelocationReservation> {
    const representative = primaryKey(envelope);
    const target = {
      ...prepare.target,
      nodeRid: encodeRoutingIdStorageHex(prepare.target.nodeRid),
      attemptGeneration: prepare.targetAttemptGeneration
    };
    const targetPlan = {
      targetDescriptor: { meshName, rid: prepare.target.nodeRid as RoutingId },
      targetDescriptorLifecycleGeneration: prepare.target.nodeGeneration,
      targetOwner: {
        ownerId: prepare.target.ownerId,
        leaseGeneration: prepare.target.ownerLeaseGeneration
      }
    };
    if ('standalone' in entries) {
      const key = { value: representative } as ZLinkAuthorityKey;
      const expected = entries.standalone;
      const recorded = expected.relocation!;
      const relocation = { ...recorded, phase: 'prepared' as const, target };
      const membership = actorMembershipTarget(
        envelope.memberships.find(({ actorKey }) => actorKey === key.value),
        this.options.localDescriptor?.(meshName)
      );
      if (membership === undefined) {
        throw new ServiceRelocationDataLostError(
          'Standalone Actor relocation has no target membership.'
        );
      }
      const prepared =
        recorded.target?.attemptGeneration === target.attemptGeneration
          ? expected
          : await this.prepareStandaloneActorAuthority(
              key,
              expected,
              relocation,
              prepare.deadlineUnixMs,
              signal
            );
      return {
        plan: targetPlan,
        prepared: { plan: targetPlan, actor: { key, expected: prepared, membership } }
      };
    }
    const authorities = await this.readTargetParticipantAuthorities(prepare, envelope, signal);
    const participants = entries.map((entry) => {
      const snapshot = authorities.get(entry.authorityKey)!;
      const expected =
        entry.authorityKey === representative
          ? snapshot
          : {
              ...snapshot,
              storeVersion: {
                value: entry.expectedStoreVersion
              } as ZLinkAuthoritySnapshot['storeVersion']
            };
      return {
        key: { value: entry.authorityKey } as ZLinkAuthorityKey,
        expected,
        ownerTransition: entry.ownerTransition,
        relocation: {
          relocationId: envelope.aggregateId,
          phase: 'prepared' as const,
          source: expected.relocation?.source ?? {
            nodeRid: encodeRoutingIdStorageHex(prepare.sourceNodeRid),
            nodeGeneration: prepare.sourceNodeGeneration,
            ownerId: expected.ownerId,
            ownerLeaseGeneration: expected.ownerLeaseGeneration
          },
          target,
          coordinator: expected.relocation?.coordinator ?? {
            nodeRid: encodeRoutingIdStorageHex(prepare.coordinator.nodeRid),
            nodeGeneration: prepare.coordinator.nodeGeneration,
            ownerId: prepare.coordinator.ownerId,
            ownerLeaseGeneration: prepare.coordinator.leaseGeneration,
            expectedStoreVersion: prepare.coordinator.expectedAuthorityStoreVersion
          },
          sourceInventorySha256: digest,
          applicationVersion: prepare.applicationVersion
        },
        authorityPayload: entry.authorityPayload,
        membershipMutation: entry.membershipMutation
      };
    });
    const plan: ServiceRelocationAggregatePlan = {
      envelope,
      sealedInventoryDigest: digest,
      participants,
      ...targetPlan,
      capacity: participants.reduce(
        (sum, participant) => addCapacity(sum, participant.expected.allocation.capacity),
        { actors: 0, spots: 0 }
      )
    };
    return {
      plan,
      prepared: await new ServiceRelocationAggregateCommitter(this.requireLocationStore()).prepare(
        plan,
        signal,
        prepare.deadlineUnixMs
      )
    };
  }

  private async prepareStandaloneActorAuthority(
    key: ZLinkAuthorityKey,
    expected: ZLinkAuthoritySnapshot,
    relocation: NonNullable<ZLinkAuthoritySnapshot['relocation']>,
    deadlineUnixMs: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot> {
    const store = this.requireLocationStore();
    let reconcile = false;
    for (;;) {
      signal?.throwIfAborted();
      if (deadlineUnixMs <= BigInt(Date.now())) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.DeadlineExceeded,
          'Standalone Actor relocation Prepare deadline exceeded.'
        );
      }
      if (!reconcile) {
        const result = await store
          .compareExchangeAuthority(
            key,
            expected.storeVersion,
            {
              kind: 'put',
              generationTransition: 'preserve',
              payload: expected.payload,
              relocation
            },
            signal
          )
          .catch((error: unknown) => {
            if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
            return undefined;
          });
        if (result?.kind === 'stored') return { ...result, kind: 'snapshot' };
        if (result?.kind === 'generationExhausted') {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InternalFailure,
            'Standalone Actor relocation Prepare exhausted Store generations.'
          );
        }
        if (result !== undefined) break;
        reconcile = true;
      }
      const current = await store.readAuthority(key, signal).catch((error: unknown) => {
        if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
        return undefined;
      });
      if (current !== undefined) {
        if (
          current.kind === 'snapshot' &&
          isSourceOwner(current, expected) &&
          Buffer.from(current.payload).equals(Buffer.from(expected.payload)) &&
          isDeepStrictEqual(current.relocation, relocation)
        )
          return current;
        if (
          current.kind !== 'snapshot' ||
          current.storeVersion.value !== expected.storeVersion.value
        )
          break;
        reconcile = false;
      }
      await waitForRelocationRetry(RELOCATION_AUTHORITY_RETRY_DELAY_MS, signal);
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ActorLocationStale,
      'Standalone Actor relocation Prepare conflicted with current authority.'
    );
  }

  private standaloneActorTargetPayload(
    prepared: StandaloneActorReservation,
    target: ServiceWireRelocationTarget
  ): Uint8Array {
    return this.authorityPayloadForTarget(prepared.actor.expected.payload, {
      owner: prepared.plan.targetOwner,
      meshName: prepared.plan.targetDescriptor.meshName,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      objectGeneration: prepared.actor.expected.objectGeneration,
      ...prepared.actor.membership
    });
  }

  authorityPayloadForTarget(
    payload: Uint8Array,
    target: {
      readonly owner: ZLinkLocationOwnerToken;
      readonly meshName: string;
      readonly nodeRid: string;
      readonly nodeGeneration: bigint;
      readonly objectGeneration: bigint;
      readonly actorSpotId?: string;
      readonly actorSpotGeneration?: bigint;
      readonly actorSpotKind?: ZLinkSpotKind.Entry | ZLinkSpotKind.User;
    }
  ): Uint8Array {
    return projectRelocationAuthorityPayload(payload, {
      owner: target.owner,
      descriptor: { meshName: target.meshName, rid: target.nodeRid },
      nodeGeneration: target.nodeGeneration,
      objectGeneration: target.objectGeneration,
      actorSpotId: target.actorSpotId,
      actorSpotGeneration: target.actorSpotGeneration,
      actorSpotKind: target.actorSpotKind
    });
  }

  // Before verification this host cannot have submitted NewOwner. Local
  // rollback need not wait for the Store to retire the reservation.
  private releaseUnpublishedReservation(reservation: TargetRelocationReservation): void {
    const signal = this.targetPublicationStop.signal;
    if (signal.aborted) return;
    const pending = this.abortTargetReservation(reservation, signal)
      .then(
        () => undefined,
        (error: unknown) => {
          if (!signal.aborted)
            this.diagnostic('error', '[zlink.runtime.relocation.target_abort_failed]', { error });
        }
      )
      .finally(() => this.targetAborts.delete(pending));
    this.targetAborts.add(pending);
  }

  private async abortTargetReservation(
    reservation: TargetRelocationReservation,
    signal = this.targetPublicationStop.signal
  ): Promise<ZLinkAuthoritySnapshot | undefined> {
    const { prepared } = reservation;
    if (!('actor' in prepared)) {
      await new ServiceRelocationAggregateCommitter(this.requireLocationStore()).abort(
        prepared,
        signal
      );
      return undefined;
    }
    const { actor, plan } = prepared;
    const { expected, key } = actor;
    if (expected.relocation?.phase !== 'prepared') return undefined;
    const mutation = {
      kind: 'put' as const,
      generationTransition: 'preserve' as const,
      payload: expected.payload,
      relocation: { ...expected.relocation, phase: 'aborted' as const }
    };
    const publication = {
      plan,
      actor: {
        ...actor,
        targetAuthorityPayload: this.standaloneActorTargetPayload(prepared, {
          nodeRid: plan.targetDescriptor.rid,
          nodeGeneration: plan.targetDescriptorLifecycleGeneration,
          ownerId: plan.targetOwner.ownerId,
          ownerLeaseGeneration: plan.targetOwner.leaseGeneration
        })
      }
    };
    const isAborted = (): boolean => signal.aborted;
    while (!isAborted()) {
      const result = await this.requireLocationStore()
        .compareExchangeAuthority(key, expected.storeVersion, mutation, signal)
        .catch((error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          return undefined;
        });
      if (result?.kind === 'stored' || isAborted()) return undefined;
      const observed = await this.readAggregateForCommitRetry(publication, signal);
      if (observed.kind === 'committed') return observed.authorities.get(key.value);
      if (observed.kind === 'stale' || isAborted()) return undefined;
      if (
        await this.exactSourceLeaseExpired(plan.targetOwner, signal).catch((error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          return false;
        })
      )
        return undefined;
      await waitForRelocationRetry(RELOCATION_AUTHORITY_RETRY_DELAY_MS, signal);
    }
    return undefined;
  }

  private async abortTargetStage(
    stagingId: string,
    stage: LocalStage,
    signal?: AbortSignal,
    disposition: 'abort' | 'replace' = 'abort'
  ): Promise<void> {
    if (stage.fallback !== undefined) stage.fallback.cancel();
    const failures: unknown[] = [];
    const reservation = stage.offer.reservation;
    const abort = disposition === 'abort';
    const standalone = abort && 'actor' in reservation.prepared;
    if (standalone && stage.cutoverReceived) {
      const publication = this.targetPublicationStop.signal;
      let committed: ZLinkAuthoritySnapshot | undefined;
      const isAborted = (): boolean => publication.aborted;
      if (!isAborted()) {
        try {
          committed = await raceAbort(
            this.abortTargetReservation(reservation, publication),
            publication
          );
        } catch (error) {
          if (!isAborted()) failures.push(error);
        }
      }
      if (committed !== undefined) {
        stage.phase = 'ready';
        stage.committedRows = new Map([[stage.staging.primaryAuthorityKey.value, committed]]);
        return this.finalizeTargetStage(
          reservation.plan.targetDescriptor.meshName,
          stagingId,
          stage,
          publication,
          committed
        );
      }
    }
    stage.outcome?.settle(false);
    stage.releaseActivation();
    // The Store fence belongs to the relocation across attempts.
    if (abort && !standalone) {
      try {
        await this.abortTargetReservation(reservation, signal);
      } catch (error) {
        failures.push(error);
      }
    }
    try {
      await stage.owner.abort(stage.staging);
      // A Store conflict may outlive successful local disposal.
      this.terminalTargets.remember(stagingId, {
        fingerprint: stage.offer.prepareFingerprint,
        discarded: true
      });
      this.targetStages.delete(stagingId);
    } catch (error) {
      failures.push(error);
    }
    stage.phase = 'failed';
    stage.releaseJoinAdmission();
    if (standalone && !stage.cutoverReceived) this.releaseUnpublishedReservation(reservation);
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(failures, 'Relocation target rollback was incomplete.');
    }
  }

  private async discardTargetStage(
    stagingId: string,
    stage: LocalStage,
    signal?: AbortSignal,
    disposition: 'abort' | 'replace' = 'abort'
  ): Promise<void> {
    stage.phase = 'failed';
    this.diagnostic('warn', '[zlink.runtime.relocation.target_staging_discarded]', {
      detail: { stagingId }
    });
    try {
      await this.abortTargetStage(stagingId, stage, signal, disposition);
    } finally {
      this.targetAssemblies.delete(stagingId);
    }
  }

  resolveTargetRequestAdmission(
    meshName: string,
    request: ServiceRelocationRequest
  ): ServiceRelocationRequestAdmission | undefined {
    if (this.targetStages.size === 0) return undefined;
    const fence = request.target;
    const key =
      request.kind === 'actor'
        ? encodeAuthorityKey('actor', request.target.actor.actorId)
        : encodeAuthorityKey(
            request.kind === 'instanceSpot' ? 'instance_spot' : 'user_spot',
            request.target.spot.spotId
          );
    const generation =
      request.kind === 'actor' ? request.target.actor.generation : request.target.spot.generation;
    const nodeRid =
      request.kind === 'actor' ? request.target.actor.nodeRid : request.target.targetNodeRid;
    for (const stage of this.targetStages.values()) {
      if (stage.phase === 'open' || stage.phase === 'failed') continue;
      const { prepare, reservation } = stage.offer;
      const target = prepare.target;
      if (
        reservation.plan.targetDescriptor.meshName !== meshName ||
        !routingIdsEqual(target.nodeRid, nodeRid) ||
        target.nodeGeneration !== fence.targetNodeGeneration
      )
        continue;
      const hidden = stage.staging.hidden.get(key.value);
      if (hidden === undefined) continue;
      const sourceGeneration = hidden.participant.authorityOwnerGeneration;
      const fromSource = namesRelocationSource(
        relocationSource(stage.offer, sourceGeneration),
        fence.authorityOwnerGeneration,
        request.sender
      );
      if (
        (stage.phase === 'ready' && !fromSource) ||
        (request.kind === 'actor' &&
          (hidden.cancelIngress === undefined || fence.authorityOwnerGeneration < sourceGeneration))
      )
        continue;
      const committed = fromSource ? targetCommitted(stage) : undefined;
      const { prepared } = reservation;
      const participant =
        'actor' in prepared
          ? {
              ...prepared.actor,
              relocation: prepared.actor.expected.relocation,
              targetAuthorityPayload: this.standaloneActorTargetPayload(prepared, target)
            }
          : prepared.plan.participants.find((value) => value.key.value === key.value)!;
      const confirm = async (signal?: AbortSignal): Promise<ServiceRelocationConfirmation> => {
        if (committed !== undefined && !(await committed)) return 'sourceKeeps';
        const current = await this.requireLocationStore().readAuthority(key, signal);
        if (current.kind !== 'snapshot') return 'stale';
        const relocation = current.relocation;
        const owner = this.options.currentOwner();
        const sameStage =
          relocation !== undefined &&
          isFinishingTargetRelocation(relocation) &&
          relocation.relocationId === stage.staging.envelope.aggregateId &&
          relocation.target?.attemptGeneration === prepare.targetAttemptGeneration &&
          relocation.sourceInventorySha256 === participant.relocation?.sourceInventorySha256;
        // Authority publication can be cleared while the original Store read is pending.
        // After opening, confirm the exact current target fence for the reserved request.
        const publicationCleared =
          (stage.phase === 'committed' || stage.phase === 'open') && relocation === undefined;
        // The source names its own owner; every other sender names the committed one.
        const sameOwner =
          fromSource ||
          (current.authorityOwnerGeneration === fence.authorityOwnerGeneration &&
            current.ownerLeaseGeneration === fence.ownerLeaseGeneration);
        const accepted =
          (sameStage || publicationCleared) &&
          current.allocation.state === 'active' &&
          current.objectGeneration === generation &&
          sameOwner &&
          current.allocation.objectKind === hidden.participant.objectKind &&
          current.allocation.descriptor.meshName === meshName &&
          isExactCommittedTarget(current, participant, reservation.plan) &&
          owner?.ownerId === target.ownerId &&
          owner.leaseGeneration === target.ownerLeaseGeneration &&
          !(await this.exactSourceLeaseExpired(owner, signal)) &&
          stage.phase !== 'failed';
        return accepted ? current.authorityOwnerGeneration : 'stale';
      };
      if (request.kind === 'actor') {
        return {
          kind: 'actor',
          route: (origin, message, buffers, reply, reject, ...rest) =>
            this.options.actorTransfer.captureTargetRequest(
              meshName,
              confirm,
              origin,
              message,
              buffers,
              reply,
              committed === undefined
                ? reject
                : (error) => void committed.then((value) => value && reject(error)),
              ...rest
            )
        };
      }
      const activation = hidden.activation;
      if (activation === undefined) continue;
      if (request.kind === 'spot') return { kind: 'spot', activation, confirm };

      const targetSpotId = request.target.spot.spotId;
      const { expected } = participant;
      const plan = reservation.plan;
      return {
        kind: 'instanceSpot',
        activation,
        confirm,
        fromSource,
        route: instanceRouteFromAuthority(targetSpotId, {
          allocation: {
            ...expected.allocation,
            descriptor: plan.targetDescriptor,
            descriptorLifecycleGeneration: plan.targetDescriptorLifecycleGeneration
          },
          objectGeneration: expected.objectGeneration,
          authorityOwnerGeneration: fence.authorityOwnerGeneration,
          ownerId: plan.targetOwner.ownerId,
          ownerLeaseGeneration: plan.targetOwner.leaseGeneration,
          // This route stays in the queued record. Publication supplies the committed StoreVersion.
          storeVersion: expected.storeVersion
        }),
        target: {
          targetSpotId,
          stableType: expected.allocation.stableType,
          objectGeneration: expected.objectGeneration
        }
      };
    }
    return undefined;
  }

  /**
   * The one target authority settlement (Location runtime §10, spec 28
   * §4.4-§4.5). Only a verified cutover lets the target submit its NewOwner
   * CAS; a transient or indeterminate result resubmits the same RelocationId
   * and expected StoreVersion while the target owner lease is valid (no
   * separate timeout, no fixed count). Before a verified cutover the target
   * only reads. It returns the committed authority, or undefined when a
   * definitive Conflict excludes this commit after reconciliation, a source
   * Preserve fence moved the source row, or the target lease ended; the
   * caller then discards the staging.
   */
  async commitTargetReservation(
    stage: LocalStage,
    { prepared }: TargetRelocationReservation,
    signal?: AbortSignal
  ): Promise<ZLinkAuthoritySnapshot | undefined> {
    const target = stage.offer.prepare.target;

    const publication =
      'actor' in prepared
        ? {
            plan: prepared.plan,
            actor: {
              ...prepared.actor,
              targetAuthorityPayload: this.standaloneActorTargetPayload(prepared, target)
            }
          }
        : prepared;
    let commit:
      | {
          readonly kind: 'aggregate';
          readonly fence: Parameters<ZLinkLocationStore['commitAggregate']>[0];
        }
      | {
          readonly kind: 'standalone';
          readonly actor: StandaloneActorReservation['actor'];
          readonly mutation: Extract<ZLinkAuthorityMutation, { kind: 'newOwner' }>;
        }
      | undefined;
    const stagingId = relocationStagingId(stage.offer.prepare);
    for (;;) {
      if (stage.phase === 'failed') return undefined;
      signal?.throwIfAborted();
      if (this.targetStageSealed(stage)) return undefined;
      let conflict = false;
      if (stage.cutoverReceived) {
        if (commit === undefined) {
          await this.openTargetIngress(stage, signal);
          const relocationId = stage.staging.envelope.aggregateId;
          const capturedRequests = [...stage.staging.hidden].flatMap(([key, hidden]) =>
            hidden.actor === undefined
              ? hidden.replayPackets.flatMap((record) =>
                  record.replyRouteId === undefined
                    ? []
                    : [
                        relocationReplyIdentity(
                          relocationId,
                          key,
                          record.source,
                          record.operationId,
                          record.replyRouteId
                        )
                      ]
                )
              : hidden.replayPackets.flatMap((packet) => {
                  if (!packet.returnResponse) return [];
                  if (packet.source === undefined)
                    return relocationReplyDataLost('Captured request has no requester.');
                  return [
                    relocationReplyIdentity(
                      relocationId,
                      key,
                      handoffSourceFence(packet.source),
                      parseHandoffOperationId(packet.messageFollowContext.operationId),
                      BigInt(packet.source.replyRouteId)
                    )
                  ];
                })
          );
          if ('actor' in publication) {
            commit = {
              kind: 'standalone',
              actor: publication.actor,
              mutation: {
                kind: 'newOwner',
                payload: publication.actor.targetAuthorityPayload,
                relocationId: stage.staging.envelope.aggregateId,
                targetAttemptGeneration: stage.offer.prepare.targetAttemptGeneration,
                acceptedReplies: capturedRequests.filter(
                  (request) => request.objectKey === publication.actor.key.value
                )
              }
            };
          } else {
            commit = { kind: 'aggregate', fence: { ...publication.fence, capturedRequests } };
          }
        }
        // A thrown provider call has an unknown result; the read below decides.
        const store = this.requireLocationStore();
        const result = await (
          commit.kind === 'aggregate'
            ? store.commitAggregate(
                commit.fence,
                signal,
                stage.offer.prepare.targetAttemptGeneration,
                { value: stage.staging.primaryAuthorityKey.value } as ZLinkAuthorityKey,
                true
              )
            : store.compareExchangeAuthority(
                commit.actor.key,
                commit.actor.expected.storeVersion,
                commit.mutation,
                signal
              )
        ).catch((error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          return undefined;
        });
        if (result?.kind === 'generationExhausted') {
          throw new Error('location_update_failed: relocation commit exhausted.');
        }
        conflict = result?.kind === 'stale' || result?.kind === 'conflict';
      }
      const observed = await this.readAggregateForCommitRetry(publication, signal);
      if ((stage as LocalStage).phase === 'failed' || this.targetStages.get(stagingId) !== stage) {
        return undefined;
      }
      if (observed.kind === 'committed') {
        stage.committedRows = observed.authorities;
        const primary = observed.authorities.get(stage.staging.primaryAuthorityKey.value);
        if (primary === undefined) {
          throw new Error('Committed relocation omitted its primary authority.');
        }
        return primary;
      }
      if (observed.kind === 'stale' || (conflict && observed.kind === 'source')) return undefined;
      // An unreadable lease is an uncertain result, not an expiry.
      if (
        await this.exactSourceLeaseExpired(
          { ownerId: target.ownerId, leaseGeneration: target.ownerLeaseGeneration },
          signal
        ).catch((error: unknown) => {
          if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
          return false;
        })
      ) {
        return undefined;
      }
      await waitForRelocationRetry(RELOCATION_AUTHORITY_RETRY_DELAY_MS, signal);
    }
  }

  async readAggregateForCommitRetry(
    prepared:
      | ServicePreparedRelocationAggregate
      | (Pick<StandaloneActorReservation, 'plan'> & {
          readonly actor: StandaloneActorPublication;
        }),
    signal?: AbortSignal
  ): Promise<
    | {
        readonly kind: 'committed';
        readonly authorities: Map<string, ZLinkAuthoritySnapshot>;
      }
    | { readonly kind: 'source' | 'unknown' | 'stale' }
  > {
    const authorities = new Map<string, ZLinkAuthoritySnapshot>();
    let source = 0;
    let committed = 0;
    const actor = 'actor' in prepared ? prepared.actor : undefined;
    const plannedOwnerGenerations =
      'plannedTargetAuthorityOwnerGenerations' in prepared
        ? prepared.plannedTargetAuthorityOwnerGenerations
        : undefined;
    const participants = 'actor' in prepared ? [prepared.actor] : prepared.plan.participants;
    for (const participant of participants) {
      let current: ZLinkAuthorityReadResult;
      try {
        current = await this.requireLocationStore().readAuthority(participant.key, signal);
      } catch (error) {
        if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
        return { kind: 'unknown' };
      }
      if (current.kind !== 'snapshot') return { kind: 'stale' };
      const expectedRelocation = actor?.expected.relocation;
      const sameAttempt =
        expectedRelocation === undefined ||
        (current.relocation?.relocationId === expectedRelocation.relocationId &&
          current.relocation.target?.attemptGeneration ===
            expectedRelocation.target?.attemptGeneration);
      const expectedOwnerGeneration = plannedOwnerGenerations?.get(participant.key.value);
      if (
        sameAttempt &&
        isExactCommittedTarget(current, participant, prepared.plan, expectedOwnerGeneration)
      ) {
        committed += 1;
        authorities.set(participant.key.value, current);
      } else if (isExactSourceAuthority(current, participant.expected)) {
        source += 1;
      } else {
        return { kind: 'stale' };
      }
    }
    if (committed === participants.length) {
      return { kind: 'committed', authorities };
    }
    return source === participants.length ? { kind: 'source' } : { kind: 'stale' };
  }

  async materializeTargetEnvelope(
    meshName: string,
    envelope: ServiceRelocationEnvelope,
    signal?: AbortSignal,
    source?: LocalTargetSource
  ): Promise<Pick<LocalStage, 'owner' | 'staging'> & { readonly target: LocalTargetPort }> {
    const target = new LocalTargetPort(this.options, meshName, envelope, source);
    const owner = new ServiceRelocationObjectRestoreOwner(
      target,
      (value) => ({ value }) as ZLinkAuthorityKey
    );
    const staging = await owner.prepare(envelope, signal);
    if (staging.id !== `${envelope.aggregateId}:${envelope.aggregateGeneration}`) {
      throw new Error('Relocation materialization returned a different staging identity.');
    }
    return { owner, staging, target };
  }

  /** Maps schema ordinals to the authoritative Location Store inventory. */
  async resolveTargetParticipantInventory(
    meshName: string,
    request: ServiceMaintenanceRelocationPrepare,
    envelope: ServiceRelocationEnvelope,
    signal?: AbortSignal
  ): Promise<{
    readonly envelope: ServiceRelocationEnvelope;
    readonly entries: TargetRelocationInventory;
    readonly digest: string;
  }> {
    const store = this.requireLocationStore();
    const primaryKey =
      request.object.kind === 'actor'
        ? encodeAuthorityKey('actor', request.object.actorId)
        : encodeAuthorityKey(
            request.object.kind === 'userSpot' ? 'user_spot' : 'instance_spot',
            request.object.spotId
          );
    const primary = await requireAuthority(store, primaryKey, signal);
    const relocation = primary.relocation;
    const aggregateId = serviceRelocationIdFromWire(request.relocation);
    if (aggregateId === undefined) throw new TypeError('Invalid relocation identity.');
    if (relocation?.relocationId !== aggregateId || aggregateId !== envelope.aggregateId) {
      throw new ServiceRelocationDataLostError('Relocation has no sealed source inventory.');
    }
    const digest = relocation.sourceInventorySha256;
    const standalone = isStandaloneActorRelocation(
      primary.allocation.objectKind,
      envelope.participants.length
    );
    let inventory: readonly StoredAggregateInventoryEntry[] | undefined;
    if (!standalone) {
      if (relocation.phase !== 'captured' || store.readAggregateInventory === undefined) {
        throw new ServiceRelocationDataLostError('Relocation has no sealed source inventory.');
      }
      try {
        inventory = await store.readAggregateInventory(
          {
            aggregateId: { value: aggregateId } as ZLinkAggregateId,
            aggregateGeneration: envelope.aggregateGeneration
          },
          digest,
          signal
        );
      } catch (error) {
        if (!isAggregateInventoryFailure(error)) throw error;
        throw new ServiceRelocationDataLostError(error.message);
      }
    }
    const entries = standalone ? [{ key: primaryKey, snapshot: primary }] : [];
    for (const entry of inventory ?? []) {
      const key = { value: entry.authorityKey } as ZLinkAuthorityKey;
      const snapshot =
        key.value === primaryKey.value ? primary : await requireAuthority(store, key, signal);
      if (
        entry.ownerTransition !== 'newOwner' ||
        (key.value === primaryKey.value
          ? relocation.coordinator.expectedStoreVersion
          : snapshot.storeVersion.value) !== entry.expectedStoreVersion
      ) {
        throw new ServiceRelocationDataLostError(
          'Participant authority differs from the sealed relocation inventory.'
        );
      }
      entries.push({ key, snapshot });
    }
    const root = envelope.participants.find((value) => value.rootSpotId !== undefined);
    const expectedRootId =
      request.object.kind === 'actor' ? request.object.actorId : request.object.spotId;
    if (
      root === undefined ||
      root.rootSpotId !== expectedRootId ||
      root.rootObjectKind !== primary.allocation.objectKind ||
      root.rootSpotGeneration !== primary.objectGeneration ||
      (root.rootObjectKind !== 'instance_spot' &&
        root.rootOwnerGeneration !== primary.authorityOwnerGeneration)
    ) {
      throw new Error('Relocation root object projection does not match Location Store.');
    }
    const transferred = new Map(
      envelope.participants.map((participant) => [participant.participantId, participant])
    );
    if (
      transferred.size !== envelope.participants.length ||
      transferred.size !== entries.length ||
      !entries.some(({ key }) => key.value === primaryKey.value)
    ) {
      throw new ServiceRelocationDataLostError(
        'Relocation payload participant inventory does not match Location Store.'
      );
    }
    const participants = entries.map(({ key, snapshot }, index) => {
      const participantId = BigInt(index + 1);
      const transferredParticipant = transferred.get(participantId);
      if (transferredParticipant === undefined) {
        throw new ServiceRelocationDataLostError(
          'Relocation payload participant identity does not match Location Store.'
        );
      }
      return {
        ...transferredParticipant,
        key: key.value,
        objectKind: snapshot.allocation.objectKind,
        stableType: snapshot.allocation.stableType,
        objectGeneration: snapshot.objectGeneration,
        authorityOwnerGeneration: snapshot.authorityOwnerGeneration
      };
    });
    if (standalone) {
      if (
        !routingIdsEqual(request.sourceNodeRid, request.coordinator.nodeRid) ||
        request.sourceNodeGeneration !== request.coordinator.nodeGeneration
      ) {
        throw new Error(
          `Relocation participant '${primaryKey.value}' authority changed before reservation.`
        );
      }
      this.requireTargetParticipantAuthority(
        request,
        envelope,
        primaryKey.value,
        participants[0]!,
        primary
      );
      const { target } = relocation;
      const attempt = request.targetAttemptGeneration;
      if (
        relocation.phase === 'captured' && target === null
          ? attempt !== FIRST_TARGET_ATTEMPT_GENERATION
          : relocation.phase !== 'prepared' ||
            target === null ||
            target.ownerId !== request.target.ownerId ||
            target.ownerLeaseGeneration !== request.target.ownerLeaseGeneration ||
            target.nodeRid !== encodeRoutingIdStorageHex(request.target.nodeRid) ||
            target.nodeGeneration !== request.target.nodeGeneration ||
            (attempt !== target.attemptGeneration && attempt !== target.attemptGeneration + 1n)
      ) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorLocationStale,
          'Standalone Actor relocation has a different target attempt.'
        );
      }
      if (
        standaloneActorInventoryDigest(
          primaryKey,
          {
            value: relocation.coordinator.expectedStoreVersion
          } as ZLinkAuthoritySnapshot['storeVersion'],
          primary.payload
        ) !== digest
      ) {
        throw new ServiceRelocationDataLostError(
          'Standalone Actor authority differs from the sealed source inventory.'
        );
      }
    }
    const memberships =
      request.object.kind === 'actor'
        ? actorRootTargetMembership(
            this.options.spotManager()!,
            { ...envelope, participants },
            this.options.localDescriptor?.(meshName),
            decodeActorAuthorityIdentity(primary.payload, primary.objectGeneration)
          )
        : entries
            .filter((entry) => entry.snapshot.allocation.objectKind === 'actor')
            .map((entry) => ({
              actorKey: entry.key.value,
              spotKey: primaryKey.value,
              spotObjectGeneration: primary.objectGeneration,
              membershipEpoch: INITIAL_MEMBERSHIP_EPOCH
            }));
    return {
      envelope: { ...envelope, participants, memberships },
      entries: inventory ?? { standalone: primary },
      digest
    };
  }

  hasDisabledRelocationObject(): boolean {
    const spotManager = this.options.spotManager();
    if (spotManager !== undefined) {
      for (const meshName of this.options.registration.spotNodes.keys()) {
        for (const activation of spotManager.relocationActivations(meshName)) {
          if (spotManager.isSpotClosing(meshName, activation.spotId)) continue;
          if (this.spotFactoryRegistration(meshName, activation)?.relocation.kind === 'disabled') {
            return true;
          }
        }
      }
    }
    const actorManager = this.options.actorManager();
    if (actorManager !== undefined) {
      for (const state of actorManager.snapshotStates()) {
        if (state.actor === undefined || state.isClosingConfirmed) continue;
        const actorType = state.actorType;
        if (actorType === undefined) continue;
        const meshRegistration =
          state.meshName !== undefined
            ? this.options.registration.spotNodes.get(state.meshName)
            : [...this.options.registration.spotNodes.values()].find((node) =>
                Object.hasOwn(node.actorFactoryRegistrations ?? {}, actorType)
              );
        if (
          meshRegistration?.actorFactoryRegistrations?.[actorType]?.relocation.kind === 'disabled'
        ) {
          return true;
        }
      }
    }
    return false;
  }

  private spotFactoryRegistration(meshName: string, activation: ZLinkSpotActivation) {
    const node = this.options.registration.spotNodes.get(meshName);
    const registrations =
      activation.domain.kind === 'user'
        ? node?.spotFactoryRegistrations
        : node?.instanceSpotFactoryRegistrations;
    return Object.values(registrations ?? {}).find(
      (value) => value.implementation === activation.spotType
    );
  }

  private spotKind(
    meshName: string,
    activation: ZLinkSpotActivation
  ): 'user_spot' | 'instance_spot' | undefined {
    return this.spotFactoryRegistration(meshName, activation) !== undefined
      ? activation.domain.kind === 'user'
        ? 'user_spot'
        : 'instance_spot'
      : undefined;
  }

  private spotRegistration(
    meshName: string,
    kind: 'user_spot' | 'instance_spot',
    stableType: string
  ) {
    const node = this.options.registration.spotNodes.get(meshName);
    const value =
      kind === 'user_spot'
        ? node?.spotFactoryRegistrations?.[stableType]
        : node?.instanceSpotFactoryRegistrations?.[stableType];
    if (value === undefined)
      throw new Error(`Relocation Spot type '${stableType}' is not registered.`);
    return value;
  }

  private actorRegistration(meshName: string, stableType: string) {
    const value =
      this.options.registration.spotNodes.get(meshName)?.actorFactoryRegistrations?.[stableType];
    if (value === undefined)
      throw new Error(`Relocation Actor type '${stableType}' is not registered.`);
    return value;
  }

  async captureApplication<T>(
    policy: { readonly kind: 'disabled' | 'recreate' | 'snapshot'; readonly adapterType?: Type },
    value: T,
    signal?: AbortSignal
  ): Promise<Uint8Array> {
    if (policy.kind === 'disabled') {
      throw new ZLinkRelocationDisabledError(
        `Relocation is disabled for '${(value as { constructor?: { name?: string } }).constructor?.name ?? 'object'}'.`
      );
    }
    if (policy.kind === 'recreate') return Buffer.alloc(0);
    const adapter = await this.createRelocationAdapter(policy.adapterType!);
    const captured = await captureRelocationAdapterState(
      adapter as ZLinkRelocationStateAdapterLike<T>,
      value,
      signal ?? new AbortController().signal
    );
    if (captured.byteLength > RELOCATION_PARTICIPANT_STATE_LIMIT_BYTES) {
      throw new ZLinkRelocationStateIncompatibleError(
        `Relocation application state exceeds the ${RELOCATION_PARTICIPANT_STATE_LIMIT_BYTES / (1024 * 1024)} MiB participant limit.`
      );
    }
    return captured;
  }

  private async createRelocationAdapter(
    adapterType: Type
  ): Promise<ZLinkRelocationStateAdapterLike<never>> {
    return (await createProviderInstance(adapterType, this.options.providerResolver)) as
      | ZLinkActorRelocationAdapter<ZLinkActor>
      | ZLinkSpotRelocationAdapter<ZLinkSpot | ZLinkInstanceSpot>;
  }

  private recordRelocationInterruption(
    meshName: string,
    unitKind: 'actor' | 'user_spot' | 'instance_spot',
    executionMode: 'spot_wide' | 'per_actor' | undefined,
    startedAt: number
  ): void {
    const seconds = Math.max(0, performance.now() - startedAt) / MILLISECONDS_PER_SECOND;
    const attributes = {
      unit_kind: unitKind,
      ...(executionMode === undefined ? {} : { execution_mode: executionMode })
    };
    this.options.metrics?.duration(METRIC_NAMES.RelocationInterruption, seconds, attributes);
    if (seconds <= 1) return;
    this.diagnostic('warn', '[zlink.runtime.relocation.changed]', {
      message: `${unitKind} admission interruption exceeded 1 second (${seconds.toFixed(3)}s).`
    });
    void this.options.runtimeEventPublisher?.publish({
      sourceName: 'zlink.runtime.relocation',
      timestamp: new Date(),
      identifier: 'zlink.runtime.relocation.changed',
      meshName,
      unitKind,
      executionMode,
      interruptionTargetExceeded: true,
      durationSeconds: seconds
    });
  }

  private sealSpotMessageFollow(
    meshName: string,
    authority: ZLinkAuthoritySnapshot,
    activation: ZLinkSpotActivation
  ): ServiceSpotMessageFollowSeal | undefined {
    const node = this.requireMeshNode(meshName);
    const seal = node.sealSpotMessageFollowIngress;
    const abort = node.abortSpotMessageFollowIngress;
    const commit = node.commitSpotMessageFollowIngress;
    if (seal === undefined && abort === undefined && commit === undefined) return undefined;
    if (seal === undefined || abort === undefined || commit === undefined) {
      throw new Error('Spot Message Follow backend support is incomplete.');
    }
    const status = node.status();
    const result = seal.call(node, {
      spot: {
        spotId: String(activation.spotId),
        generation: authority.objectGeneration
      },
      targetNodeRid: String(status.routingId),
      targetNodeGeneration: status.lifecycleGeneration,
      authorityOwnerGeneration: authority.authorityOwnerGeneration,
      ownerLeaseGeneration: authority.ownerLeaseGeneration,
      storeVersion: authority.storeVersion.value
    });
    if (result === undefined) {
      throw new Error(
        `Spot '${String(activation.spotId)}' ingress could not be sealed for relocation.`
      );
    }
    return result;
  }

  private async freezeSpotRelocationIngress(
    meshName: string,
    seal: ServiceSpotMessageFollowSeal | undefined
  ): Promise<readonly ServiceWireFrozenRecord[]> {
    if (seal === undefined) return [];
    const node = this.requireMeshNode(meshName);
    if (node.freezeSpotRelocationIngress === undefined) {
      throw new Error('Spot relocation ingress capture is unavailable.');
    }
    return await node.freezeSpotRelocationIngress(seal);
  }

  /** The held work that belongs to the relocation payload. */
  private async captureSpotIngress(
    meshName: string,
    seal: ServiceSpotMessageFollowSeal | undefined
  ): Promise<readonly ServiceRelocationQueuedMessage[]> {
    const records = await this.freezeSpotRelocationIngress(meshName, seal);
    return records.map((payload, index) => ({ sequence: BigInt(index + 1), payload }));
  }

  /** §4.4: the turn that fixes the boundary also ends the source's subscriptions. */
  private freezeSpotBoundary(
    meshName: string,
    activation: ZLinkSpotActivation,
    seal: ServiceSpotMessageFollowSeal | undefined
  ): Promise<readonly ServiceWireFrozenRecord[]> {
    activation.actorDispatch?.closeSubscriptions();
    return this.freezeSpotRelocationIngress(meshName, seal);
  }

  /** Returns the held work to the source queue, then matches publishes to the Spot again. */
  private restoreSpotIngress(
    meshName: string,
    activation: ZLinkSpotActivation,
    seal: ServiceSpotMessageFollowSeal
  ): void {
    const node = this.requireMeshNode(meshName);
    const abort = node.abortSpotMessageFollowIngress;
    try {
      if (abort === undefined || !abort.call(node, seal)) {
        throw new Error('Spot Message Follow abort fence became stale.');
      }
    } finally {
      activation.actorDispatch?.openSubscriptions();
    }
  }

  /**
   * Ends a sealed source Spot for good. Its held work follows the committed authority, or ends as
   * Unavailable when there is none to follow. A cleanup that fails after the seal committed is
   * reported once the held work has ended.
   */
  private async retireSpotSeal(
    meshName: string,
    activation: ZLinkSpotActivation,
    capture: Awaited<ReturnType<ZLinkSpotActivation['captureRelocation']>> | undefined,
    messageFollow: ServiceSpotMessageFollowSeal | undefined,
    followAuthority: ZLinkAuthoritySnapshot | undefined
  ): Promise<void> {
    let cleanupFailure: { readonly error: unknown } | undefined;
    const committed =
      capture !== undefined &&
      (await activation.commitRelocation(capture).catch((error: unknown) => {
        // A stale seal resolves false; only the cleanup of a committed seal rejects.
        cleanupFailure = { error };
        return true;
      }));
    if (!committed) {
      throw new Error(`Spot '${String(activation.spotId)}' relocation seal became stale.`);
    }
    try {
      if (messageFollow !== undefined) {
        await this.commitSpotMessageFollow(meshName, messageFollow, followAuthority, activation);
      }
    } catch (error) {
      if (cleanupFailure === undefined) throw error;
      this.diagnostic('error', '[zlink.runtime.relocation.source_cleanup_failed]', { error });
    }
    if (cleanupFailure !== undefined) throw cleanupFailure.error;
  }

  /** Ends a sealed source Spot whose owner ended. A failure here must not keep later units held. */
  private async discardSpotSeal(
    meshName: string,
    activation: ZLinkSpotActivation,
    capture: Awaited<ReturnType<ZLinkSpotActivation['captureRelocation']>> | undefined,
    messageFollow: ServiceSpotMessageFollowSeal | undefined
  ): Promise<void> {
    try {
      await this.retireSpotSeal(meshName, activation, capture, messageFollow, undefined);
    } catch (error) {
      this.diagnostic('error', '[zlink.runtime.relocation.source_cleanup_failed]', { error });
    }
  }

  private async commitSpotMessageFollow(
    meshName: string,
    seal: ServiceSpotMessageFollowSeal,
    committed: ZLinkAuthoritySnapshot | undefined,
    activation: ZLinkSpotActivation
  ): Promise<void> {
    const node = this.requireMeshNode(meshName);
    const commit = node.commitSpotMessageFollowIngress;
    if (commit === undefined) {
      throw new Error('Spot Message Follow backend support is incomplete.');
    }
    const accepted = await commit.call(
      node,
      seal,
      committed === undefined
        ? null
        : {
            spot: {
              spotId: String(activation.spotId),
              generation: committed.objectGeneration
            },
            targetNodeRid: String(committed.allocation.descriptor.rid),
            targetNodeGeneration: committed.allocation.descriptorLifecycleGeneration,
            authorityOwnerGeneration: committed.authorityOwnerGeneration,
            ownerId: committed.ownerId,
            ownerLeaseGeneration: committed.ownerLeaseGeneration,
            storeVersion: committed.storeVersion.value
          },
      this.relocationLimits().messageFollowDurationMs
    );
    if (!accepted) {
      throw new Error(`Spot '${String(activation.spotId)}' Message Follow route became stale.`);
    }
  }

  private requireLocationStore() {
    const value = this.options.locationStore();
    if (value === undefined) throw new Error('Host relocation requires a Location Store.');
    return value;
  }

  private requireSpotManager(): DefaultZLinkSpotManager {
    const value = this.options.spotManager();
    if (value === undefined) throw new Error('Host relocation requires the Spot manager.');
    return value;
  }

  afterSpotCloseDecision<T>(
    meshName: string,
    spotId: RoutingId,
    seal: () => T,
    signal?: AbortSignal
  ): T | Promise<T> {
    const manager = this.requireSpotManager();
    const sealAfterDecision = (): T => {
      if (manager.isSpotClosing(meshName, spotId)) {
        throw new ServiceRelocationObjectClosingError(`Spot '${String(spotId)}' is closing.`);
      }
      return seal();
    };
    const decision = manager.pendingSpotCloseDecision(meshName, spotId);
    if (decision === undefined) return sealAfterDecision();
    return (signal === undefined ? decision : raceAbort(decision, signal)).then(sealAfterDecision);
  }

  private isCapturedSpotClosed(activation: ZLinkSpotActivation): boolean {
    const candidate = activation as Partial<Pick<ZLinkSpotActivation, 'isClosed'>>;
    return candidate.isClosed === true;
  }

  private isCapturedSpotClosingOrClosed(
    meshName: string,
    activation: ZLinkSpotActivation
  ): boolean {
    if (this.isCapturedSpotClosed(activation)) return true;
    const options = this.options as Partial<Pick<ZLinkHostRelocationOptions, 'spotManager'>>;
    const manager = options.spotManager?.() as
      | Partial<Pick<DefaultZLinkSpotManager, 'resolveRelocationActivation' | 'isSpotClosing'>>
      | undefined;
    const current = manager?.resolveRelocationActivation?.(meshName, activation.spotId);
    if (current !== undefined && current !== activation) return false;
    return manager?.isSpotClosing?.(meshName, activation.spotId) === true;
  }

  private async ensureSpotActivationRelocatable(
    meshName: string,
    activation: ZLinkSpotActivation,
    signal?: AbortSignal
  ): Promise<'active' | 'skipped'> {
    const options = this.options as Partial<Pick<ZLinkHostRelocationOptions, 'spotManager'>>;
    const manager = options.spotManager?.() as
      | Partial<
          Pick<
            DefaultZLinkSpotManager,
            'resolveRelocationActivation' | 'wasDiscardedDuringRelocation'
          >
        >
      | undefined;
    const checkDiscard = () => {
      if (manager?.wasDiscardedDuringRelocation?.(activation) === true) {
        throw new ServiceRelocationDiscardedObjectError(
          'Spot was discarded after execution right loss during relocation.'
        );
      }
    };
    checkDiscard();
    if (this.isCapturedSpotClosed(activation)) return 'skipped';
    if (await this.awaitSpotCloseDecision(meshName, activation.spotId, signal)) {
      return 'skipped';
    }
    checkDiscard();
    if (this.isCapturedSpotClosed(activation)) return 'skipped';
    if (typeof manager?.resolveRelocationActivation === 'function') {
      const current = manager.resolveRelocationActivation(meshName, activation.spotId);
      if (current !== activation) {
        if (this.isCapturedSpotClosingOrClosed(meshName, activation)) return 'skipped';
        throw new Error(`Spot '${String(activation.spotId)}' activation is no longer active.`);
      }
    }
    return 'active';
  }

  /** @internal */
  async awaitSpotCloseDecision(
    meshName: string,
    spotId: RoutingId,
    signal?: AbortSignal
  ): Promise<boolean> {
    const options = this.options as Partial<Pick<ZLinkHostRelocationOptions, 'spotManager'>>;
    const manager = options.spotManager?.() as
      | Partial<Pick<DefaultZLinkSpotManager, 'isSpotClosing' | 'pendingSpotCloseDecision'>>
      | undefined;
    if (manager === undefined) return false;
    let waited: Promise<void> | undefined;
    for (;;) {
      if (manager.isSpotClosing?.(meshName, spotId) === true) return true;
      const decision = manager.pendingSpotCloseDecision?.(meshName, spotId);
      if (decision === undefined || decision === waited) {
        return manager.isSpotClosing?.(meshName, spotId) === true;
      }
      waited = decision;
      await (signal === undefined ? decision : raceAbort(decision, signal));
    }
  }

  private isSourceOwnerLeaseLost(sourceOwner?: ZLinkLocationOwnerToken): boolean {
    if (this.options.cleanupLeaseUsable?.() === false) return true;
    if (sourceOwner === undefined) return false;
    const current = this.options.currentOwner();
    return (
      current === undefined ||
      current.ownerId !== sourceOwner.ownerId ||
      current.leaseGeneration !== sourceOwner.leaseGeneration
    );
  }

  private createDiscardedActorRelocationError(
    state: ZLinkActorRuntimeState,
    sourceOwner?: ZLinkLocationOwnerToken
  ): Error {
    const message = `Actor '${state.actorId}' was discarded after execution right loss during relocation.`;
    return this.isSourceOwnerLeaseLost(sourceOwner)
      ? new ServiceRelocationAuthorityError(message)
      : new ServiceRelocationDiscardedObjectError(message);
  }

  private isActorClosingOrGone(state: ZLinkActorRuntimeState): boolean {
    if (state.isExecutionDiscarded) return false;
    const options = this.options as Partial<Pick<ZLinkHostRelocationOptions, 'actorManager'>>;
    const actorManager = options.actorManager?.() as
      Partial<Pick<DefaultZLinkActorManager, 'getState'>> | undefined;
    if (state.isClosingConfirmed === true) return true;
    if (actorManager?.getState !== undefined && actorManager.getState(state.actorId) !== state) {
      return true;
    }
    return state.actor === undefined;
  }

  private async shouldSkipClosingActor(
    state: ZLinkActorRuntimeState,
    retainSourceForActorJoin: boolean,
    signal?: AbortSignal
  ): Promise<boolean> {
    if (retainSourceForActorJoin || state.isExecutionDiscarded) return false;
    if (typeof state.awaitClosingDecision === 'function') {
      const decision = state.awaitClosingDecision();
      if (await (signal === undefined ? decision : raceAbort(decision, signal))) return true;
    } else if (state.isDestroying === true) {
      return true;
    }
    const options = this.options as Partial<Pick<ZLinkHostRelocationOptions, 'actorManager'>>;
    const actorManager = options.actorManager?.() as
      Partial<Pick<DefaultZLinkActorManager, 'getState'>> | undefined;
    if (actorManager?.getState !== undefined && actorManager.getState(state.actorId) !== state) {
      return true;
    }
    return state.actor === undefined;
  }

  private isLocalClosingAuthority(
    snapshot: ZLinkAuthoritySnapshot,
    meshName: string,
    local: ZLinkActorRuntimeState | ZLinkSpotActivation,
    kind: 'actor' | 'user_spot' | 'instance_spot'
  ): boolean {
    if (snapshot.payload.byteLength === 0) return false;
    const actor = 'actorId' in local;
    const id = actor ? local.actorId : String(local.spotId);
    const generation = actor ? local.nativeActorRef?.generation : local.objectGeneration;
    let closing;
    try {
      if (actor) {
        const identity = decodeActorAuthorityIdentity(snapshot.payload, snapshot.objectGeneration);
        if (identity.state !== 'closing') return false;
        closing = {
          kind: 'actor' as const,
          id: identity.actor.actorId,
          ownerId: identity.owner.ownerId,
          ownerLeaseGeneration: identity.owner.leaseGeneration,
          ownerMeshName: identity.meshName,
          ownerNodeRid: identity.actor.nodeRid,
          ownerNodeGeneration: identity.ownerNodeGeneration
        };
      } else {
        const spot = decodeServiceClosingSpotAuthority(
          serviceRelocationAuthorityApplicationPayload(snapshot.payload)
        );
        if (spot === undefined) return false;
        closing = { ...spot, id: spot.spotId };
      }
    } catch {
      return false;
    }

    const node = this.requireMeshNode(meshName).status();
    const allocation = snapshot.allocation;
    if (
      allocation.objectKind !== kind ||
      closing.kind !== kind ||
      closing.id !== id ||
      snapshot.objectGeneration !== generation ||
      !this.isTargetOwnerStillActive(snapshot) ||
      closing.ownerId !== snapshot.ownerId ||
      closing.ownerLeaseGeneration !== snapshot.ownerLeaseGeneration ||
      closing.ownerMeshName !== meshName ||
      allocation.descriptor.meshName !== meshName ||
      !routingIdsEqual(allocation.descriptor.rid, node.routingId) ||
      allocation.descriptorLifecycleGeneration !== node.lifecycleGeneration ||
      !routingIdsEqual(closing.ownerNodeRid, node.routingId) ||
      closing.ownerNodeGeneration !== node.lifecycleGeneration
    ) {
      throw new Error(`Closing authority for '${id}' does not match local generation or owner.`);
    }
    return true;
  }

  private requireActorManager(): DefaultZLinkActorManager {
    const value = this.options.actorManager();
    if (value === undefined) throw new Error('Host relocation requires the Actor manager.');
    return value;
  }

  private relocationLimits() {
    const configured = (
      this.options.registration as unknown as
        | {
            readonly locations?: {
              readonly options?: Partial<typeof zlinkRuntimeDefaultLocationOptions>;
            };
          }
        | undefined
    )?.locations?.options;
    return {
      ...zlinkRuntimeDefaultLocationOptions,
      ...(configured ?? {})
    };
  }

  /** @internal */
  requireMeshNode(meshName: string): ZLinkBackendMeshNode {
    const value = this.options.meshNode(meshName);
    if (value === undefined) throw new Error(`RouteMesh '${meshName}' is not started.`);
    return value;
  }

  private async sendInfrastructureControl(
    meshName: string,
    targetNodeRid: RoutingId,
    record: Uint8Array | readonly Uint8Array[]
  ): Promise<SubmitResult> {
    const node = this.requireMeshNode(meshName);
    const send = node.sendInfrastructureControl;
    if (send === undefined) {
      // Compatibility backends may expose raw RouteMesh delivery through the
      // ordinary node-send port. Production Node backends provide the
      // dedicated service-control API above, so this branch neither changes
      // their framing nor turns a missing send into an immediate terminal:
      // command 42 still owns its configured deadline while admission waits.
      if (Array.isArray(record)) {
        return await node.sendToNode(
          targetNodeRid,
          record.map((frame) => Buffer.from(frame))
        );
      }
      return await node.sendToNode(targetNodeRid, Buffer.from(record as Uint8Array));
    }
    if (Array.isArray(record)) {
      const sendFrames = node.sendInfrastructureControlFrames;
      if (sendFrames !== undefined) {
        return await sendFrames.call(node, targetNodeRid, record);
      }
      // Legacy in-memory backends have no multipart ingress. They exercise
      // the canonical frame only; production Node backends implement the
      // explicit multipart capability above.
      return await send.call(node, targetNodeRid, record[0]!);
    }
    return await send.call(node, targetNodeRid, record);
  }

  private async requestInfrastructureControl(
    meshName: string,
    targetNodeRid: RoutingId,
    frames: readonly Uint8Array[],
    timeoutMs: number,
    signal?: AbortSignal,
    onSubmitted?: (signal: AbortSignal) => Promise<void>,
    requestOperation?: PendingOperation<unknown>,
    targetNodeGeneration?: bigint
  ): Promise<readonly Uint8Array[]> {
    const node = this.requireMeshNode(meshName);
    const request = node.requestInfrastructureControlFrames;
    if (request === undefined) {
      throw new Error('RouteMesh backend cannot submit bare infrastructure requests.');
    }
    return await request.call(node, targetNodeRid, frames, {
      timeoutMs,
      signal,
      onSubmitted,
      requestOperation,
      targetNodeGeneration
    });
  }
}

/** Installs the route this node serves for a Spot it owns, from the authority of that Spot. */
export function publishOwnedSpotRoutes(
  node: ZLinkBackendMeshNode | undefined,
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
): void {
  const route = {
    spot: { spotId, generation: authority.objectGeneration },
    targetNodeRid: String(authority.allocation.descriptor.rid),
    targetNodeGeneration: authority.allocation.descriptorLifecycleGeneration,
    authorityOwnerGeneration: authority.authorityOwnerGeneration,
    ownerLeaseGeneration: authority.ownerLeaseGeneration,
    storeVersion: authority.storeVersion.value
  };
  node?.rememberSpotRoute?.(route);
  if (authority.allocation.objectKind === 'instance_spot') {
    node?.registerInstanceIntent?.(
      authority.allocation.stableType,
      instanceRouteFromAuthority(spotId, authority)
    );
  }
}

function committedSpotRoute<TKind extends ZLinkSpotKind.User | ZLinkSpotKind.Instance>(
  meshName: string,
  spotId: RoutingId,
  spotKind: TKind,
  targetNodeRid: RoutingId,
  authority: ZLinkAuthoritySnapshot | undefined
): ZLinkSpotRouteTarget & { readonly spotKind: TKind } {
  return {
    routerChannelId: meshName,
    targetNodeRid,
    spotId,
    spotKind,
    targetSpotGeneration: authority?.objectGeneration,
    targetNodeGeneration: authority?.allocation.descriptorLifecycleGeneration,
    authorityOwnerGeneration: authority?.authorityOwnerGeneration,
    targetOwnerId: authority?.ownerId,
    ownerLeaseGeneration: authority?.ownerLeaseGeneration,
    authorityStoreVersion: authority?.storeVersion.value
  };
}

function canonicalActorJoinRecovery(
  participants: readonly ServiceRelocationParticipant[]
): CanonicalActorJoinRecovery | undefined {
  const matches = participants.flatMap((participant) =>
    participant.queuedMessages.flatMap((message) => {
      const recovery =
        message.payload instanceof Uint8Array
          ? undefined
          : projectCanonicalActorJoinRecovery(message.payload);
      return recovery === undefined ? [] : [recovery];
    })
  );
  if (matches.length > 1) {
    throw new Error('Actor relocation contains duplicate canonical Join recovery records.');
  }
  return matches[0];
}

function actorJoinAdmissionIdentity(
  envelope: ServiceRelocationEnvelope,
  recovery = canonicalActorJoinRecovery(envelope.participants)
): string {
  return recovery?.request.handoffId ?? envelope.aggregateId;
}

function actorRootTargetMembership(
  manager: DefaultZLinkSpotManager | undefined,
  envelope: ServiceRelocationEnvelope,
  localDescriptor: ZLinkMeshNodeDescriptor | undefined,
  source: ReturnType<typeof decodeActorAuthorityIdentity>
): readonly ServiceRelocationMembership[] {
  const recovery = canonicalActorJoinRecovery(envelope.participants);
  const actor = envelope.participants.find((value) => value.objectKind === 'actor');
  if (actor === undefined) {
    throw new Error('Actor relocation has no Actor participant.');
  }
  const admissionId = actorJoinAdmissionIdentity(envelope, recovery);
  const admission = manager?.formalRemoteActorAdmissions.get(admissionId)?.admission;
  if (
    admission?.actorId === decodeAuthorityKey({ value: actor.key } as ZLinkAuthorityKey).globalId
  ) {
    return [
      {
        actorKey: actor.key,
        spotKey: encodeAuthorityKey('user_spot', String(admission.spotId)).value,
        spotObjectGeneration: admission.targetSpotGeneration,
        membershipEpoch: admission.expectedMembershipEpoch
      }
    ];
  }
  if (recovery !== undefined) {
    throw new Error(
      `Actor relocation '${envelope.aggregateId}' has no accepted target membership.`
    );
  }

  // Maintenance preserves the logical PerActor User Spot (§10.2) or uses
  // the target's startup Entry Spot for an Entry member (§10.1).
  const sourceUserSpot = source.spotKind === ZLinkSpotKind.User ? source : undefined;
  const spotId = sourceUserSpot?.spotId ?? localDescriptor?.entrySpotId;
  const spotGeneration = sourceUserSpot?.spotGeneration ?? localDescriptor?.lifecycleGeneration;
  if (spotId === undefined || spotGeneration === undefined) {
    throw new Error(`Actor relocation '${envelope.aggregateId}' has no target Entry membership.`);
  }
  return [
    {
      actorKey: actor.key,
      spotKey: encodeAuthorityKey('user_spot', spotId).value,
      spotObjectGeneration: spotGeneration,
      membershipEpoch: INITIAL_MEMBERSHIP_EPOCH
    }
  ];
}

/** The owner lease and node that prepared one target stage. */
interface LocalTargetSource {
  readonly ownerId: string;
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
}

function relocationSource(
  offer: TargetRelocationOffer,
  authorityOwnerGeneration: bigint
): ServiceRelocatedOwner['source'] {
  return {
    nodeRid: offer.authenticatedSourceNodeRid,
    nodeGeneration: offer.prepare.coordinator.nodeGeneration,
    authorityOwnerGeneration
  };
}

function targetCommitted(stage: LocalStage): Promise<boolean> {
  if (stage.phase === 'committed') return Promise.resolve(true);
  if (stage.outcome === undefined) {
    let settle!: (committed: boolean) => void;
    const committed = new Promise<boolean>((resolve) => (settle = resolve));
    stage.outcome = { committed, settle };
  }
  return stage.outcome.committed;
}

class LocalTargetPort implements ServiceRelocationTargetObjectPort<LocalHidden> {
  private readonly joinAdmissionId: string;

  constructor(
    private readonly options: ZLinkHostRelocationOptions,
    private readonly meshName: string,
    private readonly envelope: ServiceRelocationEnvelope,
    private readonly source?: LocalTargetSource
  ) {
    this.joinAdmissionId = actorJoinAdmissionIdentity(envelope);
  }

  async createHidden(
    participant: ServiceRelocationParticipant,
    signal?: AbortSignal
  ): Promise<LocalHidden> {
    const identity = decodeAuthorityKey({ value: participant.key } as ZLinkAuthorityKey).globalId;
    if (participant.objectKind === 'actor') {
      if (participant.timers.length !== 0) {
        throw new Error('Actor relocation cannot restore a Spot timer.');
      }
      const membership = this.envelope.memberships.find(
        (value) => value.actorKey === participant.key
      );
      if (membership === undefined)
        throw new Error(`Actor '${identity}' relocation membership is missing.`);
      const targetMembership = actorMembershipTarget(
        membership,
        this.options.localDescriptor?.(this.meshName)
      )!;
      if (targetMembership.actorSpotKind === ZLinkSpotKind.Entry) {
        await this.options.ensureEntryActivation?.(this.meshName);
      }
      // Accepted Actor Join already owns the temporary queue for its attempt.
      const joinAdmission = this.options
        .spotManager()
        ?.formalRemoteActorAdmissions.get(this.joinAdmissionId);
      let cancelIngress: LocalHidden['cancelIngress'];
      const actor = await this.requireActorManager().prepareRelocationActor(
        identity,
        participant.stableType,
        participant.objectGeneration,
        participant.authorityOwnerGeneration,
        targetMembership.actorSpotKind === ZLinkSpotKind.Entry
          ? undefined
          : (targetMembership.actorSpotId as RoutingId),
        targetMembership.actorSpotGeneration,
        membership.membershipEpoch,
        signal,
        undefined,
        joinAdmission?.admission.actorId !== identity
          ? () => {
              cancelIngress = this.options.actorTransfer.beginRelocationTargetIngress(
                identity,
                participant.objectGeneration
              );
              return cancelIngress;
            }
          : undefined
      );
      return {
        authorityKey: participant.key,
        participant,
        actor,
        cancelIngress,
        initialized: false,
        replayPackets: []
      };
    }
    const registration = this.registration(participant.objectKind, participant.stableType);
    const activation = await this.requireSpotManager().prepareRelocationSpot(
      this.meshName,
      participant.objectKind,
      participant.stableType,
      registration.implementation as Type<ZLinkSpot | ZLinkInstanceSpot>,
      identity as RoutingId,
      participant.objectGeneration,
      participant.authorityOwnerGeneration,
      participant.timers.map((value) => ({
        name: value.timerId,
        handlerType: value.handlerType,
        periodMs: value.intervalMs,
        overrunPolicy: value.overrunPolicy as never,
        maxCatchUpTicks: value.maxCatchUpTicks,
        stopOnUnhandledException: value.stopOnUnhandledException,
        startedAtUnixMs: value.startedAtUnixMs,
        deliveryIndex: value.deliveryIndex,
        lastScheduledIndex: value.lastScheduledIndex,
        nextDueAtUnixMs: value.dueAtUnixMs,
        pendingTicks: value.pendingTicks
      })),
      signal
    );
    const hidden: LocalSpotHidden = {
      authorityKey: participant.key,
      participant,
      activation,
      openIngress:
        participant.objectKind === 'user_spot'
          ? () => {
              this.admitSpotReplay(hidden);
              activation.actorDispatch?.openSubscriptions();
            }
          : undefined,
      initialized: false,
      replayPackets: []
    };
    return hidden;
  }

  async restoreApplicationState(
    hidden: LocalHidden,
    payload: Uint8Array,
    signal?: AbortSignal
  ): Promise<void> {
    const registration = this.registration(
      hidden.participant.objectKind,
      hidden.participant.stableType
    );
    if (registration.relocation.kind === 'recreate') {
      if (payload.byteLength !== 0) throw new Error('Recreate relocation contains snapshot state.');
      return;
    }
    if (registration.relocation.kind !== 'snapshot') {
      throw new Error(`Relocation is disabled for '${hidden.participant.stableType}'.`);
    }
    const adapter = (await createProviderInstance(
      registration.relocation.adapterType,
      this.options.providerResolver
    )) as
      | ZLinkActorRelocationAdapter<ZLinkActor>
      | ZLinkSpotRelocationAdapter<ZLinkSpot | ZLinkInstanceSpot>;
    const instance = (hidden.actor ?? hidden.activation.spot) as never;
    await restoreRelocationAdapterState(
      adapter as ZLinkRelocationStateAdapterLike<unknown>,
      instance,
      payload,
      signal ?? new AbortController().signal
    );
  }

  async restoreMemberships(
    hidden: ReadonlyMap<string, LocalHidden>,
    memberships: readonly ServiceRelocationMembership[]
  ): Promise<void> {
    for (const membership of memberships) {
      const actor = hidden.get(membership.actorKey)?.actor;
      const targetMembership = actorMembershipTarget(
        membership,
        this.options.localDescriptor?.(this.meshName)
      )!;
      const spotIdentity = targetMembership.actorSpotId;
      let spot = hidden.get(membership.spotKey)?.activation;
      if (spot === undefined) {
        const relocatedSpot = this.requireSpotManager().resolveRelocationActivation(
          this.meshName,
          spotIdentity as RoutingId
        );
        if (relocatedSpot?.objectGeneration === membership.spotObjectGeneration) {
          spot = relocatedSpot;
        }
      }
      if (actor === undefined) throw new Error('Relocation membership Actor staging is missing.');
      const state = this.requireActorManager().getState(actor.context.actorId)!;
      if (targetMembership.actorSpotKind === ZLinkSpotKind.Entry) {
        // Entry Spot identity is published as a Location membership key, but
        // it is not a User Spot activation in the Actor runtime. The native
        // restore already received the target MeshNode RID as its Entry
        // membership; clearing the framework Spot state keeps dispatch on the
        // local Entry Spot path after the target commit.
        state.clearJoinedSpot();
      } else {
        state.setJoinedSpot(
          spotIdentity as RoutingId,
          spot?.spot,
          membership.membershipEpoch,
          membership.spotObjectGeneration
        );
      }
      spot?.commitActorJoin(actor);
    }
  }

  async publish(
    hidden: LocalHidden,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void> {
    if (hidden.actor !== undefined) {
      const store = this.requireLocationStore();
      const current = await requireAuthority(store, {
        value: hidden.authorityKey
      } as ZLinkAuthorityKey);
      const actorId = hidden.actor.context.actorId;
      this.options.observeActorAuthorityVersion?.(actorId, current.storeVersion.value);
      const node = this.options.meshNode(this.meshName);
      const restore = node?.restoreActorAuthority;
      if (node === undefined || restore === undefined) {
        throw new Error(
          `Relocation Actor '${actorId}' native authority publication is unavailable.`
        );
      }
      const native = node.actorLookup(actorId);
      restore.call(
        node,
        actorId,
        hidden.participant.stableType,
        current.objectGeneration,
        current.authorityOwnerGeneration,
        String(native.spotId),
        native.spotGeneration,
        native.membershipEpoch
      );
      this.rememberSource(node, 'actor', actorId, hidden, current);
      this.requireActorManager().adoptCreatedAuthority(actorId, current);
      hidden.targetAuthorityOwnerGeneration = current.authorityOwnerGeneration;
    } else {
      const registration = this.registration(
        hidden.participant.objectKind,
        hidden.participant.stableType
      );
      const applicationSignaled =
        hidden.participant.objectKind === 'user_spot' &&
        registration.options?.relocationCoordinationMode ===
          ZLinkSpotRelocationCoordinationMode.ApplicationSignaled;
      // createHidden could only predict the owner generation; the native Spot
      // takes the committed authority, as the Actor branch does above.
      const node = this.options.meshNode(this.meshName);
      node?.restoreSpotAuthority?.(
        String(hidden.activation.spotId),
        // createHidden stages an activation only for a Spot participant.
        hidden.participant.objectKind as 'user_spot' | 'instance_spot',
        hidden.participant.stableType,
        authority.objectGeneration,
        authority.authorityOwnerGeneration
      );
      this.rememberSource(node, 'spot', String(hidden.activation.spotId), hidden, authority);
      // Tracking starts first, so that publication binds the execution to its record.
      if (hidden.participant.objectKind === 'user_spot') {
        this.options.confirmAuthority?.(
          { value: hidden.authorityKey } as ZLinkAuthorityKey,
          authority
        );
      } else {
        this.options.trackInstanceSpot?.({
          meshName: this.meshName,
          spotId: hidden.activation.spotId,
          stableType: hidden.participant.stableType,
          nodeRid: authority.allocation.descriptor.rid,
          nodeGeneration: authority.allocation.descriptorLifecycleGeneration,
          objectGeneration: authority.objectGeneration,
          authorityOwnerGeneration: authority.authorityOwnerGeneration,
          ownerId: authority.ownerId,
          ownerLeaseGeneration: authority.ownerLeaseGeneration,
          storeVersion: authority.storeVersion.value,
          authority,
          deactivate: () => this.requireSpotManager().abortRelocationSpot(hidden.activation!)
        });
      }
      if (hidden.replayCompletion === undefined && hidden.replayPackets.length !== 0)
        this.admitSpotReplay(hidden);
      hidden.confirmReplay?.(true);
      hidden.replayPackets.length = 0;
      try {
        await this.requireSpotManager().publishRelocationSpot(
          hidden.activation,
          applicationSignaled ? () => hidden.activation.notifyRelocatedBoundary() : undefined,
          signal
        );
      } catch (error) {
        // The committed authority leaves with this owner; no local execution uses its record.
        this.options.forgetSpotAuthority?.(this.meshName, hidden.activation.spotId);
        throw error;
      }
      publishOwnedSpotRoutes(node, String(hidden.activation.spotId), authority);
    }
    hidden.initialized = true;
  }

  /** Relocation flow §4.4: the source may still relay records that name the owner it was. */
  private rememberSource(
    node: ZLinkBackendMeshNode | undefined,
    kind: ServiceRelocatedOwner['kind'],
    id: string,
    { participant }: LocalHidden,
    authority: ZLinkAuthoritySnapshot
  ): void {
    if (this.source === undefined) return;
    const { nodeRid, nodeGeneration } = this.source;
    node?.rememberRelocatedOwner?.(
      {
        kind,
        id,
        objectGeneration: authority.objectGeneration,
        source: {
          nodeRid,
          nodeGeneration,
          authorityOwnerGeneration: participant.authorityOwnerGeneration
        },
        authorityOwnerGeneration: authority.authorityOwnerGeneration,
        ownerId: authority.ownerId,
        ownerLeaseGeneration: authority.ownerLeaseGeneration
      },
      this.options.registration.locations.options.messageFollowDurationMs ??
        zlinkRuntimeDefaultLocationOptions.messageFollowDurationMs
    );
  }

  async restoreBoundSession(hidden: LocalHidden, payload: Uint8Array): Promise<void> {
    const carried = decodeActorSession(payload);
    if (hidden.actor === undefined || carried === undefined) return;
    const actorId = hidden.actor.context.actorId;
    const state = this.requireActorManager().getState(actorId);
    const node = this.options.meshNode(this.meshName);
    if (
      state?.nativeActorRef === undefined ||
      node?.restoreActorSessionBinding === undefined ||
      carried.sessionNodeRid === undefined ||
      carried.sessionRid === undefined ||
      carried.bindingGeneration === undefined
    ) {
      throw new Error(`Relocation Actor '${actorId}' cannot restore its Session binding.`);
    }
    node.restoreActorSessionBinding(
      state.nativeActorRef,
      carried.sessionNodeRid,
      carried.sessionRid,
      carried.bindingGeneration,
      carried
    );
  }

  async replayQueuedMessage(
    hidden: LocalHidden,
    message: ServiceRelocationQueuedMessage
  ): Promise<void> {
    if (hidden.actor === undefined) {
      const frozen = message.payload;
      if (frozen instanceof Uint8Array) {
        throw new ServiceWireProtocolError('Staged Spot work requires a frozen record.');
      }
      const payload = frozen.applicationPayload;
      if (!frozenRecordTargetsSpot(frozen, hidden)) {
        throw new Error('Frozen message does not target the staged Spot.');
      }
      if (
        payload?.packetName !== SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME ||
        payload.contentType !== SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
      ) {
        throw new Error('Frozen Spot application envelope is invalid.');
      }
      // A payload that does not split into its parts is refused before the target commit.
      decodeMultipartParts(payload.bytes, (part) => part);
      hidden.replayPackets.push(frozen);
      return;
    }
    const recovery =
      message.payload instanceof Uint8Array
        ? undefined
        : projectCanonicalActorJoinRecovery(message.payload);
    if (recovery !== undefined) {
      if (recovery.request.actorId !== hidden.actor.context.actorId) {
        throw new Error('Canonical Actor Join recovery names a different staged Actor.');
      }
      await this.requireSpotManager().restoreCanonicalActorJoinRecovery(recovery);
      return;
    }
    const sequence =
      message.sequence === 0n
        ? BigInt((hidden.replayPackets.at(-1)?.index ?? -1) + 2)
        : message.sequence;
    const state = this.requireActorManager().getState(hidden.actor.context.actorId);
    if (state === undefined) throw new Error('Relocated Actor state is not staged.');
    const packet = decodeQueuedHandoffPacket(
      { sequence, payload: message.payload },
      this.source?.ownerId,
      state.meshName
    );
    hidden.replayPackets.push(packet);
  }

  private admitSpotReplay(hidden: LocalSpotHidden): void {
    const manager = this.requireSpotManager();
    const admission = {
      activation: hidden.activation,
      confirmed: new Promise<boolean>((resolve) => (hidden.confirmReplay = resolve))
    };
    const acquirePermit = this.options.acquireSpotReplayPermit;
    const dispatch =
      hidden.participant.objectKind === 'instance_spot'
        ? manager.dispatchMeshInstance.bind(manager)
        : manager.dispatchMeshSpot.bind(manager);
    const owner = {
      ownerKind: ReadyOwnerKind.Spot,
      domain: ReadyDomain.Application,
      spotId: hidden.activation.spotId,
      actor: null
    };
    hidden.replayCompletion = Promise.all(
      hidden.replayPackets.map(async (record, index) => {
        let terminal: Promise<void> | undefined;
        const replay = decodeRelocatedSpotRecord(
          record,
          String(hidden.activation.spotId),
          (...result) => {
            if (terminal !== undefined || hidden.onReplayResult === undefined) return false;
            terminal = hidden.onReplayResult(record, BigInt(index + 1), result);
            void terminal.catch(() => undefined);
            return true;
          },
          {
            ...admission,
            restoredIndex: index,
            preparePermit:
              acquirePermit === undefined
                ? undefined
                : () =>
                    acquirePermit(
                      (record.recordBytes?.byteLength ?? 0) + (record.rawPayload?.byteLength ?? 0)
                    )
          }
        );
        await dispatch(this.meshName, owner, replay);
        await terminal;
      })
    ).then(() => undefined);
    void hidden.replayCompletion.catch(() => undefined);
  }

  async openAdmission(hidden: LocalHidden): Promise<void> {
    if (hidden.actor !== undefined) {
      this.requireActorManager().publishRelocationActor(hidden.actor.context.actorId);
      this.requireSpotManager().openActorJoinRelocation(
        this.meshName,
        this.joinAdmissionId,
        hidden.actor
      );
    }
  }

  normalize(hidden: LocalHidden): Promise<void> {
    if (hidden.actor === undefined) return hidden.replayCompletion ?? Promise.resolve();
    if (hidden.replayStart === undefined || hidden.onReplayResult === undefined) {
      throw new Error('Relocated Actor backlog has no target activation owner.');
    }
    const terminal = this.options.actorTransfer.admitRelocationPrefix(
      hidden.actor,
      hidden.participant.objectGeneration,
      hidden.replayPackets,
      hidden.replayStart,
      hidden.onReplayResult
    );
    hidden.replayPackets.length = 0;
    return terminal;
  }

  async abort(hidden: LocalHidden): Promise<void> {
    if (hidden.actor !== undefined) {
      hidden.cancelIngress?.();
      await this.requireActorManager().abortRelocationActor(hidden.actor.context.actorId);
    } else {
      hidden.confirmReplay?.(false);
      await this.requireSpotManager().abortRelocationSpot(hidden.activation);
    }
  }

  private registration(kind: ServiceRelocationParticipant['objectKind'], stableType: string): any {
    const node = this.options.registration.spotNodes.get(this.meshName);
    const value =
      kind === 'actor'
        ? node?.actorFactoryRegistrations?.[stableType]
        : kind === 'user_spot'
          ? node?.spotFactoryRegistrations?.[stableType]
          : node?.instanceSpotFactoryRegistrations?.[stableType];
    if (value === undefined) throw new Error(`Relocation type '${stableType}' is not registered.`);
    return value;
  }

  private requireLocationStore() {
    const store = this.options.locationStore();
    if (store === undefined) throw new Error('Relocation target Location Store is unavailable.');
    return store;
  }

  private requireSpotManager(): DefaultZLinkSpotManager {
    const manager = this.options.spotManager();
    if (manager === undefined) throw new Error('Relocation target Spot manager is unavailable.');
    return manager;
  }

  private requireActorManager(): DefaultZLinkActorManager {
    const manager = this.options.actorManager();
    if (manager === undefined) throw new Error('Relocation target Actor manager is unavailable.');
    return manager;
  }
}

/** A publish names no target Spot; its record belongs to the User Spot that received it. */
function frozenRecordTargetsSpot(
  { publish, target, instanceSpot }: ServiceWireFrozenRecord,
  { participant, activation }: LocalSpotHidden
): boolean {
  const spotId = String(activation.spotId);
  if (participant.objectKind === 'instance_spot') {
    const route = instanceSpot?.route;
    return (
      route?.targetSpotId === spotId &&
      route.objectGeneration === participant.objectGeneration &&
      route.authorityOwnerGeneration === participant.authorityOwnerGeneration
    );
  }
  return (
    publish !== undefined ||
    (target?.kind === 'spot' &&
      target.spotId === spotId &&
      target.generation === participant.objectGeneration &&
      target.authorityOwnerGeneration === participant.authorityOwnerGeneration)
  );
}

class MissingRelocationAuthorityError extends Error {
  constructor(key: string) {
    super(`Authority '${key}' is missing.`);
    this.name = 'MissingRelocationAuthorityError';
  }
}

async function requireAuthority(
  store: Pick<ZLinkLocationStore, 'readAuthority'>,
  key: ZLinkAuthorityKey,
  signal?: AbortSignal
): Promise<ZLinkAuthoritySnapshot> {
  const current = await store.readAuthority(key, signal);
  if (current.kind !== 'snapshot') throw new MissingRelocationAuthorityError(key.value);
  return current;
}

function markCurrentRelocationUnitSkipped(): void {
  const tracker = relocationUnitOutcome.getStore();
  if (tracker !== undefined) tracker.skipped = true;
}

function isObjectClosingError(error: unknown): boolean {
  return error instanceof ServiceRelocationObjectClosingError;
}

function sameAuthorityOwner(
  current: ZLinkAuthoritySnapshot,
  expectedGenerations: Pick<
    ZLinkAuthoritySnapshot,
    'objectGeneration' | 'authorityOwnerGeneration'
  >,
  primary: ZLinkAuthoritySnapshot
): boolean {
  return (
    current.objectGeneration === expectedGenerations.objectGeneration &&
    current.authorityOwnerGeneration === expectedGenerations.authorityOwnerGeneration &&
    current.ownerId === primary.ownerId &&
    current.ownerLeaseGeneration === primary.ownerLeaseGeneration
  );
}

function requireUnchangedSourceAuthority(
  current: ZLinkAuthoritySnapshot,
  expectedGenerations: Pick<
    ZLinkAuthoritySnapshot,
    'objectGeneration' | 'authorityOwnerGeneration'
  >,
  primary: ZLinkAuthoritySnapshot
): void {
  if (!sameAuthorityOwner(current, expectedGenerations, primary)) {
    throw new Error('Relocation source authority changed before capture publication.');
  }
}

// Past the owner switch and still published: source cleanup (activated, cleaning) or publication
// release after completion (completed until clearTargetRelocationPublication), #5371.
function isFinishingTargetRelocation(
  relocation: ZLinkAuthoritySnapshot['relocation']
): relocation is NonNullable<ZLinkAuthoritySnapshot['relocation']> {
  return (
    relocation?.phase === 'committed' ||
    relocation?.phase === 'activating' ||
    relocation?.phase === 'activated' ||
    relocation?.phase === 'cleaning' ||
    relocation?.phase === 'completed'
  );
}

// A root Actor relocation contains one authority. Spot-root relocations own the aggregate.
function isStandaloneActorRelocation(
  rootKind: ZLinkAuthoritySnapshot['allocation']['objectKind'],
  participantCount: number
): boolean {
  return rootKind === 'actor' && participantCount === 1;
}

function actorMembershipTarget(
  membership: ServiceRelocationMembership | undefined,
  localDescriptor: ZLinkMeshNodeDescriptor | undefined
):
  | {
      readonly actorSpotId: string;
      readonly actorSpotGeneration: bigint;
      readonly actorSpotKind: ZLinkSpotKind.Entry | ZLinkSpotKind.User;
    }
  | undefined {
  if (membership === undefined) return undefined;
  const spotId = decodeAuthorityKey({ value: membership.spotKey } as ZLinkAuthorityKey).globalId;
  return {
    actorSpotId: spotId,
    actorSpotGeneration: membership.spotObjectGeneration,
    actorSpotKind:
      spotId === localDescriptor?.entrySpotId ? ZLinkSpotKind.Entry : ZLinkSpotKind.User
  };
}

function primaryKey(envelope: ServiceRelocationEnvelope): string {
  return serviceRelocationRepresentativeAuthorityKey(envelope);
}

function relocationTargetRequirements(
  values: readonly RelocationTargetRequirement[]
): readonly RelocationTargetRequirement[] {
  const grouped = new Map<string, RelocationTargetRequirement>();
  for (const value of values) {
    const key = `${value.objectKind}\0${value.stableType}\0${value.policy}`;
    const existing = grouped.get(key);
    grouped.set(
      key,
      existing === undefined ? value : { ...existing, count: existing.count + value.count }
    );
  }
  return [...grouped.values()];
}

function relocationTargetSupports(
  descriptor: ZLinkMeshNodeDescriptor,
  requirements: readonly RelocationTargetRequirement[]
): boolean {
  if (
    descriptor.activationConcurrency.limit !== 0 &&
    descriptor.activationConcurrency.active >= descriptor.activationConcurrency.limit
  ) {
    return false;
  }
  const actorCount = requirements
    .filter((value) => value.objectKind === 'actor')
    .reduce((sum, value) => sum + value.count, 0);
  const spotCount = requirements
    .filter((value) => value.objectKind !== 'actor')
    .reduce((sum, value) => sum + value.count, 0);
  if (
    (descriptor.populationCapacity.actors.limit !== 0 &&
      descriptor.populationCapacity.actors.active +
        descriptor.populationCapacity.actors.reserved +
        actorCount >
        descriptor.populationCapacity.actors.limit) ||
    (descriptor.populationCapacity.spots.limit !== 0 &&
      descriptor.populationCapacity.spots.active +
        descriptor.populationCapacity.spots.reserved +
        spotCount >
        descriptor.populationCapacity.spots.limit)
  ) {
    return false;
  }
  for (const requirement of requirements) {
    if (
      !descriptor.objectCapabilities.some(
        (capability) =>
          capability.objectKind === requirement.objectKind &&
          capability.stableType === requirement.stableType &&
          capability.policy === requirement.policy
      )
    ) {
      return false;
    }
    if (requirement.objectKind !== 'actor') {
      const capacity = descriptor.populationCapacity.spotTypes.find(
        (value) =>
          value.objectKind === requirement.objectKind && value.stableType === requirement.stableType
      );
      if (
        capacity === undefined ||
        (capacity.limit !== 0 &&
          capacity.active + capacity.reserved + requirement.count > capacity.limit)
      ) {
        return false;
      }
    }
  }
  return true;
}

function selectWeightedRelocationTarget(
  candidates: readonly ZLinkMeshNodeDescriptor[]
): ZLinkMeshNodeDescriptor | undefined {
  const total = candidates.reduce((sum, value) => sum + value.placementWeight, 0);
  if (total <= 0) return undefined;
  let selected = Math.random() * total;
  for (const candidate of candidates) {
    selected -= candidate.placementWeight;
    if (selected < 0) return candidate;
  }
  return candidates.at(-1);
}

interface RelocationTerminalCompletion {
  readonly index: number;
  readonly operationId: string;
  readonly source: NonNullable<ZLinkActorHandoffPacket['source']>;
  readonly result: ZLinkActorHandoffResult;
}

export function decodeQueuedHandoffPacket(
  message: ServiceRelocationQueuedMessage,
  sourceOwnerId?: string,
  meshName?: string
): ZLinkActorHandoffPacket {
  const frozen = message.payload instanceof Uint8Array ? undefined : message.payload;
  if (frozen?.applicationPayload?.packetName === SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME) {
    return decodeMultipartHandoffPacket(frozen, message.sequence, sourceOwnerId, meshName);
  }
  const value = JSON.parse(
    Buffer.from(frozen?.applicationPayload?.bytes ?? (message.payload as Uint8Array)).toString(
      'utf8'
    )
  ) as Record<string, unknown>;
  const index = value.index;
  if (!Number.isSafeInteger(index) || (index as number) < 0) {
    throw new TypeError('Relocation Actor packet index is invalid.');
  }
  const messageFollowOrigin = decodeQueuedMessageFollowOrigin(value.messageFollowOrigin);
  const decoded = decodeHandoffBacklog([
    {
      ...value,
      index: 0,
      ...(messageFollowOrigin === undefined ? {} : { messageFollowOrigin })
    }
  ])[0]!;
  const requestSource =
    decoded.source === undefined ? undefined : handoffSourceFence(decoded.source);
  if (
    messageFollowOrigin !== undefined &&
    requestSource !== undefined &&
    routingIdsEqual(messageFollowOrigin.sourceNodeRid, requestSource.nodeRid)
  ) {
    return {
      ...decoded,
      index: index as number,
      messageFollowOrigin: {
        ...messageFollowOrigin,
        requestSource
      }
    };
  }
  return { ...decoded, index: index as number };
}

function decodeMultipartHandoffPacket(
  frozen: ServiceWireFrozenRecord,
  sequence: bigint,
  sourceOwnerId: string | undefined,
  meshName: string | undefined
): ZLinkActorHandoffPacket {
  const { applicationPayload, target, operationId, replyRouteId } = frozen;
  if (
    applicationPayload?.contentType !== SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE ||
    target?.kind !== 'actor' ||
    sourceOwnerId === undefined ||
    sequence <= 0n ||
    sequence > BigInt(Number.MAX_SAFE_INTEGER)
  ) {
    throw new TypeError('Frozen Actor multipart record has an invalid relocation fence.');
  }
  const parts = decodeMultipartParts(applicationPayload.bytes, ZLinkBufferMessage.fromOwned);
  if (parts.length !== 2) {
    throw new TypeError('Frozen Actor multipart requires a stream header and body.');
  }
  const [header, body] = parts;
  const request = replyRouteId !== undefined;
  const operation =
    operationId.high.toString(16).padStart(16, '0') +
    operationId.low.toString(16).padStart(16, '0');
  const messageFollowOrigin = request
    ? {
        requestSource: frozen.source,
        boundSession: frozen.boundSession,
        sourceNodeRid: frozen.source.nodeRid,
        originalOperation: operationId,
        originalReplyRouteId: replyRouteId,
        target: {
          actor: {
            actorId: target.actorId,
            generation: target.generation,
            nodeRid: target.targetNodeRid
          },
          targetNodeGeneration: target.targetNodeGeneration,
          authorityOwnerGeneration: target.authorityOwnerGeneration,
          ownerLeaseGeneration: target.ownerLeaseGeneration
        }
      }
    : undefined;
  return {
    index: Number(sequence - 1n),
    header: header!.data().toString('base64'),
    payload: body!.data().toString('base64'),
    returnResponse: request,
    source: originalHandoffRequestSource(messageFollowOrigin),
    messageFollowOrigin,
    messageFollowContext: createInitialActorMessageFollowContext(
      {
        meshName: meshName ?? '',
        actorRef: { nodeRid: target.targetNodeRid, objectGeneration: target.generation },
        ownerId: sourceOwnerId,
        ownerLeaseGeneration: target.ownerLeaseGeneration,
        ownerNodeGeneration: target.targetNodeGeneration,
        authorityOwnerGeneration: target.authorityOwnerGeneration
      },
      parts,
      request,
      request ? decodeActorRequestDeadlineUnixMs(header!.data()) : undefined,
      request ? operation : undefined,
      operation,
      request ? operation : undefined,
      frozen.messageFollowHopCount
    )
  };
}

/**
 * The JSON relocation envelope remains the Stage 1 container, but Actor
 * backlog entries are frozen service-wire records before it leaves source
 * ownership. This makes correlation, reply route and canonical payload
 * validation part of the captured record rather than an ad-hoc JSON packet.
 */
function canonicalizeCapturedHandoffBacklog(
  envelope: ServiceRelocationEnvelope,
  coordinator: ServiceWireRelocationCoordinatorFence,
  target: ServiceWireRelocationTarget,
  meshName: string
): ServiceRelocationEnvelope {
  return {
    ...envelope,
    participants: envelope.participants.map((participant) =>
      participant.objectKind !== 'actor'
        ? participant
        : {
            ...participant,
            queuedMessages: participant.queuedMessages.map((message) => ({
              ...message,
              payload: canonicalQueuedFrozenRecord(
                participant,
                message,
                coordinator,
                target,
                meshName
              )
            }))
          }
    )
  };
}

function previousActorMembership(
  authority: ZLinkAuthoritySnapshot
): PreviousActorMembership | undefined {
  const source = decodeActorAuthorityIdentity(authority.payload, authority.objectGeneration);
  if (source.spotId === '' || source.spotGeneration === 0n) return undefined;
  return {
    previousMembershipSpotId: source.spotId,
    previousMembershipSpotObjectGeneration: source.spotGeneration
  };
}

function appendCanonicalActorJoinRecovery(
  envelope: ServiceRelocationEnvelope,
  profile: SourceActorJoinProfile,
  coordinator: ServiceWireRelocationCoordinatorFence,
  sourceAuthoritySnapshot: ZLinkAuthoritySnapshot
): ServiceRelocationEnvelope {
  const recovery = profile.canonicalRecovery!;
  const actorType = profile.state.actorType;
  const sourceAuthority = decodeActorAuthorityIdentity(
    sourceAuthoritySnapshot.payload,
    sourceAuthoritySnapshot.objectGeneration
  );
  if (
    actorType === undefined ||
    sourceAuthority.actor.actorId !== profile.state.actorId ||
    sourceAuthority.actor.objectGeneration !== profile.sourceActorRef.generation ||
    !routingIdsEqual(
      sourceAuthority.actor.nodeRid,
      profile.sourceActorRef.nodeRid as unknown as RoutingId
    ) ||
    sourceAuthority.ownerNodeGeneration !== recovery.actorNodeGeneration ||
    sourceAuthoritySnapshot.authorityOwnerGeneration !== profile.state.locationGeneration
  ) {
    throw new Error(
      `Actor '${profile.state.actorId}' canonical Join recovery identity is incomplete.`
    );
  }
  const attachment = { attached: false };
  const participants = envelope.participants.map((participant) => {
    if (
      participant.objectKind !== 'actor' ||
      decodeAuthorityKey({ value: participant.key } as ZLinkAuthorityKey).globalId !==
        profile.state.actorId
    ) {
      return participant;
    }
    if (attachment.attached)
      throw new Error('Canonical Actor Join recovery has duplicate Actor participants.');
    attachment.attached = true;
    const encoded = captureCanonicalActorJoinRecoverySavedWork({
      actorId: profile.state.actorId,
      actorType,
      handoffId: recovery.handoffId,
      // The command-28 target admitted this same fenced Store authority. Keep
      // its CurrentSpotId as the recovery identity instead of projecting the
      // application Actor state (which may already name an Entry fallback).
      sourceSpotId: sourceAuthority.spotId,
      sourceNodeRid: profile.sourceActorRef.nodeRid as unknown as RoutingId,
      actorGeneration: profile.sourceActorRef.generation,
      actorAuthorityOwnerGeneration: sourceAuthoritySnapshot.authorityOwnerGeneration,
      actorNodeGeneration: recovery.actorNodeGeneration,
      expectedOwnerLeaseGeneration: recovery.expectedOwnerLeaseGeneration,
      relocationId: envelope.aggregateId,
      relocationContentType: profile.relocationContentType,
      requestContentType: recovery.requestContentType,
      request: recovery.request,
      targetSpotId: String(profile.targetSpotId),
      targetNodeRid: profile.targetNodeRid,
      targetNodeGeneration: recovery.targetNodeGeneration,
      targetSpotGeneration: recovery.targetSpotGeneration,
      targetAuthorityOwnerGeneration: recovery.targetAuthorityOwnerGeneration,
      targetSpotAuthorityOwnerGeneration: recovery.targetSpotAuthorityOwnerGeneration,
      coordinator: {
        ownerId: coordinator.ownerId,
        leaseGeneration: coordinator.leaseGeneration,
        nodeRid: coordinator.nodeRid as RoutingId,
        nodeGeneration: coordinator.nodeGeneration,
        expectedAuthorityStoreVersion: coordinator.expectedAuthorityStoreVersion
      },
      operationId: profile.operationId,
      completionRequested: profile.completionRequested,
      ...(recovery.replyContentType === undefined
        ? {}
        : { replyContentType: recovery.replyContentType }),
      reply: recovery.reply
    });
    return {
      ...participant,
      queuedMessages: [
        { sequence: 1n, payload: encoded },
        ...participant.queuedMessages.map((message) => ({
          ...message,
          sequence: message.sequence + 1n
        }))
      ]
    };
  });
  if (!attachment.attached)
    throw new Error('Canonical Actor Join recovery Actor participant is missing.');
  return { ...envelope, participants };
}

function relocationWireId(value: string): { readonly high: bigint; readonly low: bigint } {
  const hex = value.replaceAll('-', '');
  if (!/^[0-9a-fA-F]{32}$/.test(hex)) {
    throw new Error(`Relocation aggregate '${value}' is not a canonical 128-bit identity.`);
  }
  const result = {
    high: BigInt(`0x${hex.slice(0, 16)}`),
    low: BigInt(`0x${hex.slice(16)}`)
  };
  if (result.high === 0n && result.low === 0n) {
    throw new Error('Relocation identity must not be zero.');
  }
  return result;
}

export function createServiceRelocationId(
  isInUse: (candidate: string) => boolean,
  entropy: (size: number) => Uint8Array = randomBytes
): string {
  for (;;) {
    const bytes = entropy(OPERATION_IDENTITY_BYTES);
    if (bytes.byteLength !== OPERATION_IDENTITY_BYTES) {
      throw new Error(
        `Relocation identity entropy must return exactly ${OPERATION_IDENTITY_BYTES} bytes.`
      );
    }
    let nonZero = false;
    for (const byte of bytes) {
      if (byte !== 0) {
        nonZero = true;
        break;
      }
    }
    if (!nonZero) continue;
    const hex = Buffer.from(bytes).toString('hex');
    const candidate =
      `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-` +
      `${hex.slice(16, 20)}-${hex.slice(20)}`;
    if (!isInUse(candidate)) return candidate;
  }
}

function sameWireId(
  left: { readonly high: bigint; readonly low: bigint },
  right: { readonly high: bigint; readonly low: bigint }
): boolean {
  return left.high === right.high && left.low === right.low;
}

function sameCoordinator(
  left: ServiceWireRelocationCoordinatorFence,
  right: ServiceWireRelocationCoordinatorFence
): boolean {
  return (
    left.ownerId === right.ownerId &&
    BigInt(left.leaseGeneration) === right.leaseGeneration &&
    routingIdsEqual(left.nodeRid, right.nodeRid) &&
    BigInt(left.nodeGeneration) === right.nodeGeneration &&
    left.expectedAuthorityStoreVersion === right.expectedAuthorityStoreVersion
  );
}

function sameRelocationTarget(
  left: ServiceWireRelocationTarget,
  right: ServiceWireRelocationTarget
): boolean {
  return (
    routingIdsEqual(left.nodeRid, right.nodeRid) &&
    BigInt(left.nodeGeneration) === right.nodeGeneration &&
    left.ownerId === right.ownerId &&
    BigInt(left.ownerLeaseGeneration) === right.ownerLeaseGeneration
  );
}

function sameRelocationObject(
  left: ServiceWireRelocationObject,
  right: ServiceWireRelocationObject
): boolean {
  if (left.kind !== right.kind || BigInt(left.objectGeneration) !== right.objectGeneration) {
    return false;
  }
  if (left.kind === 'actor' && right.kind === 'actor') {
    return (
      left.actorId === right.actorId &&
      BigInt(left.expectedAuthorityOwnerGeneration) === right.expectedAuthorityOwnerGeneration
    );
  }
  if (left.kind === 'userSpot' && right.kind === 'userSpot') {
    return (
      left.spotId === right.spotId &&
      BigInt(left.expectedAuthorityOwnerGeneration) === right.expectedAuthorityOwnerGeneration
    );
  }
  return (
    left.kind === 'instanceSpot' &&
    right.kind === 'instanceSpot' &&
    left.spotId === right.spotId &&
    left.stableType === right.stableType
  );
}

function isExactSourceAuthority(
  current: ZLinkAuthoritySnapshot,
  expected: ZLinkAuthoritySnapshot
): boolean {
  return (
    current.storeVersion.value === expected.storeVersion.value && isSourceOwner(current, expected)
  );
}

/** The same source tenure owns the row, at any StoreVersion. */
function isSourceOwner(current: ZLinkAuthoritySnapshot, expected: ZLinkAuthoritySnapshot): boolean {
  return (
    sameAuthorityOwner(current, expected, expected) &&
    current.allocation.state === expected.allocation.state &&
    current.allocation.objectKind === expected.allocation.objectKind &&
    current.allocation.stableType === expected.allocation.stableType &&
    routingIdsEqual(current.allocation.descriptor.rid, expected.allocation.descriptor.rid) &&
    current.allocation.descriptorLifecycleGeneration ===
      expected.allocation.descriptorLifecycleGeneration
  );
}

function isExactCommittedTarget(
  current: ZLinkAuthoritySnapshot,
  participant:
    | Pick<
        ServiceRelocationAggregateParticipantPlan,
        'expected' | 'authorityPayload' | 'ownerTransition'
      >
    | StandaloneActorPublication,
  {
    targetOwner,
    targetDescriptor,
    targetDescriptorLifecycleGeneration
  }: StandaloneActorReservation['plan'],
  expectedAuthorityOwnerGeneration?: bigint
): boolean {
  const { expected } = participant;
  if ('ownerTransition' in participant && participant.ownerTransition === 'preserve') {
    return (
      sameAuthorityOwner(current, expected, expected) &&
      Buffer.from(current.payload).equals(Buffer.from(participant.authorityPayload))
    );
  }
  const ownerGenerationMatches =
    expectedAuthorityOwnerGeneration !== undefined
      ? current.authorityOwnerGeneration === expectedAuthorityOwnerGeneration
      : current.authorityOwnerGeneration > expected.authorityOwnerGeneration;
  if (
    current.objectGeneration !== expected.objectGeneration ||
    !ownerGenerationMatches ||
    current.ownerId !== targetOwner.ownerId ||
    current.ownerLeaseGeneration !== targetOwner.leaseGeneration ||
    !routingIdsEqual(current.allocation.descriptor.rid, targetDescriptor.rid) ||
    current.allocation.descriptorLifecycleGeneration !== targetDescriptorLifecycleGeneration
  ) {
    return false;
  }
  // An aggregate plan holds the sealed source bytes. Compare the bytes the Store commits.
  const payload =
    'targetAuthorityPayload' in participant
      ? participant.targetAuthorityPayload
      : projectRelocationAuthorityPayload(participant.authorityPayload, {
          owner: targetOwner,
          descriptor: targetDescriptor,
          nodeGeneration: targetDescriptorLifecycleGeneration,
          objectGeneration: expected.objectGeneration,
          ownerTransition: participant.ownerTransition
        });
  return Buffer.from(current.payload).equals(Buffer.from(payload));
}

async function waitForRelocationRetry(delayMs: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const aborted = () => {
      if (timer !== undefined) clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener('abort', aborted, { once: true });
    timer = setTimeout(() => {
      signal?.removeEventListener('abort', aborted);
      resolve();
    }, delayMs);
  });
}

function sameRequestSource(
  left: ServiceWireRequestSourceFence,
  right: ServiceWireRequestSourceFence
): boolean {
  return (
    left.ownerId === right.ownerId &&
    left.leaseGeneration === right.leaseGeneration &&
    routingIdsEqual(left.nodeRid, right.nodeRid) &&
    left.nodeGeneration === right.nodeGeneration
  );
}

function handoffSourceFence(
  value: NonNullable<ZLinkActorHandoffPacket['source']>
): ServiceWireRequestSourceFence {
  return {
    ownerId: value.ownerId,
    leaseGeneration: BigInt(value.ownerLeaseGeneration),
    nodeRid: decodeRoutingId(value.nodeRid, value.nodeRidHex),
    nodeGeneration: BigInt(value.nodeGeneration)
  };
}

function maintenanceReplyRelay(
  stage: LocalStage,
  coordinator: ServiceWireRelocationCoordinatorFence,
  participantId: bigint,
  completion: RelocationTerminalCompletion,
  reply: readonly Buffer[] | undefined
): ServiceMaintenanceReplyRelay {
  const terminal = completion.result.ok
    ? { terminalResult: RequestResult.Ok, failureCode: ServiceWireFrameworkErrorCode.none }
    : internalFrameworkWireReply(
        completion.result.errorKind ?? ZLinkFrameworkInternalErrorKind.RequestFailed
      );
  return {
    relocation: relocationWireId(stage.staging.envelope.aggregateId),
    targetAttemptGeneration: stage.offer.prepare.targetAttemptGeneration,
    coordinator,
    operation: parseHandoffOperationId(completion.operationId),
    replyRouteId: BigInt(completion.source.replyRouteId),
    participantId,
    sequence: BigInt(completion.index + 1),
    ...terminal,
    ...(reply === undefined
      ? {}
      : {
          payload: {
            packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
            contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
            bytes: encodeMultipartPayload(reply)
          }
        })
  };
}

function handoffResultFromRelay(relay: ServiceMaintenanceReplyRelay): ZLinkActorHandoffResult {
  if (relay.sequence > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new TypeError('Relocation terminal sequence exceeds the Node index range.');
  }
  const { payload, terminalResult, failureCode } = relay;
  const index = Number(relay.sequence - 1n);
  if (terminalResult !== RequestResult.Ok) {
    if (payload !== undefined) {
      throw new TypeError('Relocation terminal payload boundary is invalid.');
    }
    return {
      index,
      ok: false,
      error: `Actor handoff failed with framework code ${failureCode}.`,
      errorKind:
        internalFrameworkErrorKindFromWireFailureCode(failureCode) ??
        requestResultToPublicErrorKind(terminalResult)
    };
  }
  if (
    payload?.packetName !== SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME ||
    payload.contentType !== SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
  ) {
    throw new TypeError('Relocation terminal payload boundary is invalid.');
  }
  try {
    const parts = decodeMultipartParts(payload.bytes, ZLinkBufferMessage.fromOwned);
    return { index, ok: true, response: readActorReply(parts) };
  } catch (error) {
    return handoffFailure(index, error);
  }
}

function wireIdText(value: { readonly high: bigint; readonly low: bigint }): string {
  return `${value.high}:${value.low}`;
}

/**
 * Tags a target-side restore failure as data loss (chunk assembly or
 * checksum verification) so relocationFailed reports failureCode 35 rather
 * than the generic internal-failure code (spec 15 §4).
 */
export class ServiceRelocationDataLostError extends Error {}

/** The local source lifecycle ended a pending relocation operation. */
export class ServiceRelocationRuntimeStoppedError extends Error {
  constructor() {
    super('Relocation runtime stopped.');
    this.name = 'AbortError';
  }
}

/** Classifies relocation failure with the error model §2.1 mapping. */
export function relocationFailedFailureCode(error: unknown): number {
  if (error instanceof ServiceRelocationDataLostError) {
    return frameworkRelocationFailureCode(ZLinkFrameworkErrorKind.DataLost);
  }
  if (error instanceof ServiceRelocationRuntimeStoppedError || isAbortError(error)) {
    return frameworkRelocationFailureCode(ZLinkFrameworkErrorKind.ShuttingDown);
  }
  if (!(error instanceof ZLinkFrameworkException)) {
    return frameworkRelocationFailureCode(ZLinkFrameworkErrorKind.InternalFailure);
  }
  return frameworkRelocationFailureCode(error);
}

function isTransientReplyRelayDeliveryFailure(error: unknown): boolean {
  const visited = new Set<unknown>();
  let current: unknown = error;
  while (current !== undefined && current !== null && !visited.has(current)) {
    visited.add(current);
    if (current instanceof ZLinkFrameworkException) {
      if (current.kind === ZLinkFrameworkErrorKind.Unavailable) return true;
    } else if (current instanceof ZLinkBackendResultError) {
      if (
        current.operation !== 'request' &&
        (current.result === SubmitResult.Backpressured ||
          current.result === SubmitResult.NotConnected ||
          current.result === SubmitResult.NotFound)
      ) {
        return true;
      }
    } else if (current instanceof Error && current.name === 'TimeoutError') {
      return true;
    } else if (
      typeof current === 'object' &&
      'code' in current &&
      typeof current.code === 'string' &&
      TRANSIENT_RELOCATION_REPLY_IO_ERROR_CODES.has(current.code)
    ) {
      return true;
    }
    current =
      typeof current === 'object' && 'cause' in current
        ? (current as { readonly cause?: unknown }).cause
        : undefined;
  }
  return false;
}

function relocationStagingId(value: {
  readonly relocation: { readonly high: bigint; readonly low: bigint };
  readonly targetAttemptGeneration: bigint;
}): string {
  return `${value.relocation.high}:${value.relocation.low}:${value.targetAttemptGeneration}`;
}

function coordinatorSource(value: ServiceWireRelocationCoordinatorFence) {
  return {
    ownerId: value.ownerId,
    leaseGeneration: value.leaseGeneration,
    nodeRid: value.nodeRid,
    nodeGeneration: value.nodeGeneration
  };
}

function relocationObject(envelope: ServiceRelocationEnvelope): ServiceWireRelocationObject {
  const participant =
    envelope.participants.find((value) => value.objectKind !== 'actor') ??
    envelope.participants[0]!;
  const identity = decodeAuthorityKey({ value: participant.key } as ZLinkAuthorityKey).globalId;
  if (participant.objectKind === 'actor') {
    return {
      kind: 'actor',
      actorId: identity,
      objectGeneration: participant.objectGeneration,
      expectedAuthorityOwnerGeneration: participant.authorityOwnerGeneration
    };
  }
  if (participant.objectKind === 'user_spot') {
    return {
      kind: 'userSpot',
      spotId: identity,
      objectGeneration: participant.objectGeneration,
      expectedAuthorityOwnerGeneration: participant.authorityOwnerGeneration
    };
  }
  return {
    kind: 'instanceSpot',
    stableType: participant.stableType,
    spotId: identity,
    objectGeneration: participant.objectGeneration
  };
}

function relocationObjectForParticipant(
  participant: ServiceRelocationParticipant
): ServiceWireRelocationObject {
  const identity = decodeAuthorityKey({ value: participant.key } as ZLinkAuthorityKey).globalId;
  if (participant.objectKind === 'actor') {
    return {
      kind: 'actor',
      actorId: identity,
      objectGeneration: participant.objectGeneration,
      expectedAuthorityOwnerGeneration: participant.authorityOwnerGeneration
    };
  }
  if (participant.objectKind === 'user_spot') {
    return {
      kind: 'userSpot',
      spotId: identity,
      objectGeneration: participant.objectGeneration,
      expectedAuthorityOwnerGeneration: participant.authorityOwnerGeneration
    };
  }
  return {
    kind: 'instanceSpot',
    stableType: participant.stableType,
    spotId: identity,
    objectGeneration: participant.objectGeneration
  };
}

function relocationReady(
  request: ServiceMaintenanceRelocationPrepare
): ServiceMaintenanceRelocationReady {
  return {
    kind: 'ready',
    relocation: request.relocation,
    targetAttemptGeneration: request.targetAttemptGeneration,
    coordinator: request.coordinator,
    target: request.target,
    object: request.object,
    senderRole: 'target'
  };
}

function relocationFailed(
  request: ServiceMaintenanceRelocationPrepare,
  failureCode: number
): ServiceMaintenanceRelocationFailed {
  return {
    kind: 'failed',
    relocation: request.relocation,
    targetAttemptGeneration: request.targetAttemptGeneration,
    coordinator: request.coordinator,
    target: request.target,
    object: request.object,
    senderRole: 'target',
    failureCode
  };
}

function validatePrepareEnvelope(
  request: ServiceMaintenanceRelocationPrepare,
  envelope: ServiceRelocationEnvelope
): void {
  if (
    !sameWireId(request.relocation, relocationWireId(envelope.aggregateId)) ||
    request.applicationVersion !== envelope.applicationVersion ||
    !sameRelocationObject(request.object, relocationObject(envelope))
  ) {
    throw new Error('Relocation Prepare does not match its immutable root identity.');
  }
}

function validateTargetOneWayControl(
  stage: LocalStage,
  request: ServiceMaintenanceRelocationData | ServiceMaintenanceRelocationCutover,
  sourceNodeRid: RoutingId
): void {
  const prepare = stage.offer.prepare;
  if (
    !routingIdsEqual(sourceNodeRid, stage.offer.authenticatedSourceNodeRid) ||
    !sameWireId(request.relocation, prepare.relocation) ||
    request.targetAttemptGeneration !== prepare.targetAttemptGeneration ||
    !sameCoordinator(request.coordinator, prepare.coordinator) ||
    (request.kind === 'cutover' && !sameRelocationObject(request.object, prepare.object))
  ) {
    throw new Error('Relocation one-way control changed its exact Prepare fence.');
  }
}

function canonicalRelayFrozenRecord(
  participant: ServiceRelocationParticipant,
  packet: ZLinkActorHandoffPacket,
  coordinator: ServiceWireRelocationCoordinatorFence,
  target: ServiceWireRelocationTarget,
  meshName: string
) {
  const message = encodeHandoffQueuedMessages([packet])[0]!;
  return canonicalQueuedFrozenRecord(participant, message, coordinator, target, meshName);
}

function combineAbortSignals(signals: readonly AbortSignal[]): {
  signal: AbortSignal;
  dispose: () => void;
} {
  const controller = new AbortController();
  const listeners: Array<{ signal: AbortSignal; listener: () => void }> = [];
  for (const signal of signals) {
    const listener = (): void => controller.abort(signal.reason);
    if (signal.aborted) {
      listener();
      break;
    }
    listeners.push({ signal, listener });
    signal.addEventListener('abort', listener, { once: true });
  }
  return {
    signal: controller.signal,
    dispose: () => {
      for (const { signal, listener } of listeners) {
        signal.removeEventListener('abort', listener);
      }
    }
  };
}

function raceAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const aborted = () => reject(signal.reason);
    signal.addEventListener('abort', aborted, { once: true });
    operation.then(
      (value) => {
        signal.removeEventListener('abort', aborted);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener('abort', aborted);
        reject(error);
      }
    );
  });
}

function canonicalQueuedFrozenRecord(
  participant: ServiceRelocationParticipant,
  message: ServiceRelocationQueuedMessage,
  coordinator: ServiceWireRelocationCoordinatorFence,
  target: ServiceWireRelocationTarget,
  meshName: string
) {
  if (participant.objectKind !== 'actor') {
    throw new Error('Only Actor object-mailbox participants can contain accepted packets.');
  }
  if (!(message.payload instanceof Uint8Array)) return message.payload;
  const packet = decodeQueuedHandoffPacket(message, undefined, meshName);
  const identity = decodeAuthorityKey({ value: participant.key } as ZLinkAuthorityKey).globalId;
  const source =
    packet.source === undefined
      ? coordinatorSource(coordinator)
      : handoffSourceFence(packet.source);
  const operationId = parseHandoffOperationId(packet.messageFollowContext.operationId);
  if (packet.returnResponse && packet.source === undefined) {
    throw new Error('Captured Actor request has no exact request-source fence.');
  }
  if (
    !packet.returnResponse &&
    packet.source === undefined &&
    packet.remoteBoundSessionTarget !== undefined
  ) {
    // A durable frozen record is permitted only for a lease-backed source.
    // Work tied to a Session connection's lifetime drains before Captured,
    // so freezing it under the coordinator's fence is a protocol error.
    throw new Error('Captured connection-bound Actor send cannot enter a relocation envelope.');
  }
  return encodeServiceWireFrozenActorApplicationRecord({
    source,
    target: {
      actorId: identity,
      objectGeneration: participant.objectGeneration,
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      authorityOwnerGeneration: participant.authorityOwnerGeneration,
      ownerLeaseGeneration: target.ownerLeaseGeneration
    },
    operationId,
    boundSession: packet.messageFollowOrigin?.boundSession,
    ...(packet.returnResponse ? { replyRouteId: BigInt(packet.source!.replyRouteId) } : {}),
    payload: {
      packetName: '__zlink.actor.handoff.accepted',
      contentType: ZlinkStreamContentType.Json,
      bytes: message.payload
    }
  });
}

function parseHandoffOperationId(value: string): { readonly high: bigint; readonly low: bigint } {
  if (!/^[0-9a-f]{32}$/.test(value)) {
    throw new Error('Captured Actor operation ID is invalid.');
  }
  const operation = {
    high: BigInt(`0x${value.slice(0, 16)}`),
    low: BigInt(`0x${value.slice(16)}`)
  };
  if (operation.high === 0n && operation.low === 0n) {
    throw new Error('Captured Actor operation ID must not be zero.');
  }
  return operation;
}

function stringifyWire(value: unknown): string {
  return JSON.stringify(value, (_key, item) => (typeof item === 'bigint' ? item.toString() : item));
}

function samePrepareIdentity(
  acceptedFingerprint: string,
  incoming: ServiceMaintenanceRelocationPrepare
): boolean {
  const accepted = JSON.parse(acceptedFingerprint) as ServiceMaintenanceRelocationPrepare;
  return (
    accepted.sourceNodeRid === incoming.sourceNodeRid &&
    BigInt(accepted.sourceNodeGeneration) === incoming.sourceNodeGeneration &&
    sameCoordinator(accepted.coordinator, incoming.coordinator) &&
    sameRelocationTarget(accepted.target, incoming.target) &&
    sameRelocationObject(accepted.object, incoming.object)
  );
}

function validateControlResponse(
  request: ZLinkServiceRelocationControlRequest,
  response: ZLinkServiceRelocationControlResponse
): void {
  if (
    request.kind !== 'prepare' ||
    response.kind !== 'ready' ||
    !sameWireId(response.relocation, request.relocation) ||
    response.targetAttemptGeneration !== request.targetAttemptGeneration ||
    !sameCoordinator(response.coordinator, request.coordinator) ||
    !sameRelocationTarget(response.target, request.target) ||
    !sameRelocationObject(response.object, request.object) ||
    response.senderRole !== 'target'
  ) {
    throw new Error('Relocation control response does not match the request fence.');
  }
}

/**
 * Same exact-identity fence as {@link validateControlResponse}, for an
 * explicit Failed(53) reply. A Failed for a different relocation identity
 * (exact ordinal/coordinator/target/object) must never resolve a different
 * pending Prepare's ACK.
 */
function validateControlFailureResponse(
  request: ZLinkServiceRelocationControlRequest,
  response: ZLinkServiceRelocationControlResponse
): asserts response is ServiceMaintenanceRelocationFailed {
  if (
    request.kind !== 'prepare' ||
    response.kind !== 'failed' ||
    !sameWireId(response.relocation, request.relocation) ||
    response.targetAttemptGeneration !== request.targetAttemptGeneration ||
    !sameCoordinator(response.coordinator, request.coordinator) ||
    !sameRelocationTarget(response.target, request.target) ||
    !sameRelocationObject(response.object, request.object) ||
    response.senderRole !== 'target'
  ) {
    throw new Error('Relocation control response does not match the request fence.');
  }
}

/** Builds the typed exception a Prepare waiter rejects with on an explicit Failed(53). */
function relocationFailureException(response: ServiceMaintenanceRelocationFailed) {
  return createInternalFrameworkException(
    internalFrameworkErrorKindFromWireFailureCode(response.failureCode) ??
      ZLinkFrameworkInternalErrorKind.RequestFailed,
    `Relocation '${response.relocation.high}:${response.relocation.low}:` +
      `${response.targetAttemptGeneration}' failed with wire failureCode ${response.failureCode}.`,
    true
  );
}

function controlAckKey(request: ZLinkServiceRelocationControlRequest): string {
  if (request.kind !== 'prepare') {
    throw new Error(`Relocation ${request.kind} is one-way and has no response key.`);
  }
  return (
    `relocation:${request.relocation.high}:${request.relocation.low}:` +
    `${request.targetAttemptGeneration}:ready`
  );
}

function sessionRelocationPendingKey(request: ServiceSessionRelocationSeal): string {
  return sessionRelocationIdentityKey(request);
}

function sessionRelocationResponseKey(response: ServiceSessionRelocationSealed): string {
  return sessionRelocationIdentityKey(response);
}

function sessionRelocationIdentityKey(
  value:
    ServiceSessionRelocationSeal | ServiceSessionRelocationSealed | ServiceSessionRelocationRoute
): string {
  return `session-relocation:${serviceSessionRelocationIdentityKey(value)}:sealed`;
}

function validateSessionRelocationResponse(
  request: ServiceSessionRelocationSeal,
  response: ServiceSessionRelocationSealed
): void {
  const sameCoordinator =
    request.coordinator.ownerId === response.coordinator.ownerId &&
    request.coordinator.leaseGeneration === response.coordinator.leaseGeneration &&
    routingIdsEqual(request.coordinator.nodeRid, response.coordinator.nodeRid) &&
    request.coordinator.nodeGeneration === response.coordinator.nodeGeneration &&
    request.coordinator.expectedAuthorityStoreVersion ===
      response.coordinator.expectedAuthorityStoreVersion;
  const sameSession =
    routingIdsEqual(request.session.sessionOwnerNodeRid, response.session.sessionOwnerNodeRid) &&
    request.session.sessionOwnerNodeGeneration === response.session.sessionOwnerNodeGeneration &&
    request.session.sessionOwnerId === response.session.sessionOwnerId &&
    request.session.sessionOwnerLeaseGeneration === response.session.sessionOwnerLeaseGeneration &&
    routingIdsEqual(request.session.sessionRid, response.session.sessionRid) &&
    request.session.bindingGeneration === response.session.bindingGeneration;
  if (
    request.relocation.high !== response.relocation.high ||
    request.relocation.low !== response.relocation.low ||
    !sameCoordinator ||
    !sameSession
  ) {
    throw new ServiceWireProtocolError('Session relocation ACK changed its exact fence.');
  }
  if (
    request.actor.actor.actorId !== response.actor.actor.actorId ||
    request.actor.actor.generation !== response.actor.actor.generation ||
    !routingIdsEqual(request.actor.actor.nodeRid, response.actor.actor.nodeRid) ||
    request.actor.targetNodeGeneration !== response.actor.targetNodeGeneration ||
    request.actor.authorityOwnerGeneration !== response.actor.authorityOwnerGeneration ||
    request.actor.ownerLeaseGeneration !== response.actor.ownerLeaseGeneration
  ) {
    throw new ServiceWireProtocolError('Command 43 ACK does not echo command 42.');
  }
}

function replyRelayIdentityKey(value: {
  readonly relocation: { readonly high: bigint; readonly low: bigint };
  readonly coordinator: ServiceWireRelocationCoordinatorFence;
  readonly operation: { readonly high: bigint; readonly low: bigint };
  readonly replyRouteId: bigint;
}): string {
  return JSON.stringify([
    value.operation.high.toString(),
    value.operation.low.toString(),
    value.replyRouteId.toString(),
    value.relocation.high.toString(),
    value.relocation.low.toString(),
    value.coordinator.ownerId,
    value.coordinator.leaseGeneration.toString(),
    encodeRoutingIdStorageHex(value.coordinator.nodeRid),
    value.coordinator.nodeGeneration.toString(),
    value.coordinator.expectedAuthorityStoreVersion
  ]);
}

function replyRelayPendingKey(
  ackTargetNodeRid: RoutingId,
  value: Parameters<typeof replyRelayIdentityKey>[0]
): string {
  return JSON.stringify([
    encodeRoutingIdStorageHex(ackTargetNodeRid),
    replyRelayIdentityKey(value)
  ]);
}

export function encodeHandoffQueuedMessages(
  backlog: readonly ZLinkActorHandoffPacket[]
): readonly ServiceRelocationQueuedMessage[] {
  return backlog.map((packet) => ({
    sequence: BigInt(packet.index) + 1n,
    payload: Buffer.from(
      JSON.stringify({
        ...packet,
        ...(packet.messageFollowOrigin === undefined
          ? {}
          : {
              messageFollowOrigin: {
                sourceNodeRid: String(packet.messageFollowOrigin.sourceNodeRid),
                sourceNodeRidHex: encodeRoutingIdStorageHex(
                  packet.messageFollowOrigin.sourceNodeRid
                ),
                originalOperation: {
                  high: packet.messageFollowOrigin.originalOperation.high.toString(),
                  low: packet.messageFollowOrigin.originalOperation.low.toString()
                },
                originalReplyRouteId: packet.messageFollowOrigin.originalReplyRouteId.toString()
              }
            })
      }),
      'utf8'
    )
  }));
}

function decodeQueuedMessageFollowOrigin(value: unknown) {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null) {
    throw new TypeError('Relocation Actor Message Follow origin is invalid.');
  }
  const origin = value as Record<string, unknown>;
  const operation = origin.originalOperation;
  if (
    typeof origin.sourceNodeRid !== 'string' ||
    origin.sourceNodeRid.length === 0 ||
    typeof operation !== 'object' ||
    operation === null
  ) {
    throw new TypeError('Relocation Actor Message Follow origin is invalid.');
  }
  const operationRecord = operation as Record<string, unknown>;
  const high = queuedMessageU64(operationRecord.high, 'originalOperation.high');
  const low = queuedMessageU64(operationRecord.low, 'originalOperation.low');
  if (high === 0n && low === 0n) {
    throw new TypeError('Relocation Actor Message Follow operation must not be zero.');
  }
  return {
    sourceNodeRid: decodeRoutingId(origin.sourceNodeRid, origin.sourceNodeRidHex),
    originalOperation: { high, low },
    originalReplyRouteId: queuedMessageU64(origin.originalReplyRouteId, 'originalReplyRouteId')
  };
}

function queuedMessageU64(value: unknown, field: string): bigint {
  if (typeof value !== 'string' || !/^(?:0|[1-9][0-9]*)$/.test(value)) {
    throw new TypeError(`Relocation Actor Message Follow ${field} is invalid.`);
  }
  const result = BigInt(value);
  if (result > UINT64_MAX) {
    throw new TypeError(`Relocation Actor Message Follow ${field} is outside u64.`);
  }
  return result;
}

function toServiceTimer(
  value: import('../spots/spot-timer').ZLinkTimerRelocationState
): ServiceRelocationTimer {
  return {
    timerId: value.name,
    handlerType: value.handlerType,
    startedAtUnixMs: value.startedAtUnixMs,
    dueAtUnixMs: value.nextDueAtUnixMs,
    intervalMs: value.periodMs,
    deliveryIndex: value.deliveryIndex,
    lastScheduledIndex: value.lastScheduledIndex,
    overrunPolicy: value.overrunPolicy,
    maxCatchUpTicks: value.maxCatchUpTicks,
    stopOnUnhandledException: value.stopOnUnhandledException,
    pendingTicks: value.pendingTicks
  };
}

const ACTOR_SESSION_JOURNAL_VERSION = 1;

function attachCanonicalBoundSessions(
  envelope: ServiceRelocationEnvelope,
  request: ServiceMaintenanceRelocationPrepare,
  meshName: string
): ServiceRelocationEnvelope {
  return {
    ...envelope,
    participants: envelope.participants.map((participant) => {
      const binding = participant.sessionBinding;
      if (binding === undefined) return participant;
      if (participant.objectKind !== 'actor')
        throw new TypeError('Session binding names a non-Actor participant.');
      const sessionNodeRid = decodeRoutingId(
        '',
        Buffer.from(binding.sessionOwnerNodeRid).toString('hex')
      );
      const sessionRid = decodeRoutingId('', Buffer.from(binding.sessionRid).toString('hex'));
      const session = {
        sessionOwnerNodeRid: sessionNodeRid as string,
        sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
        sessionOwnerId: binding.sessionOwnerId,
        sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
        sessionRid: sessionRid as string,
        bindingGeneration: binding.bindingGeneration
      };
      const target: ZLinkRemoteBoundSessionTarget = {
        routerChannelId: meshName,
        targetNodeRid: sessionNodeRid,
        spotId:
          request.object.kind === 'actor'
            ? ((participant.rootSpotId ?? '') as RoutingId)
            : (request.object.spotId as RoutingId),
        sessionNodeRid,
        sessionRid,
        sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
        sessionOwnerId: binding.sessionOwnerId,
        sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
        bindingGeneration: binding.bindingGeneration,
        previousAuthorityOwnerGeneration: participant.authorityOwnerGeneration,
        relocationSealId: envelope.aggregateId,
        serviceWireRelocation: {
          relocation: request.relocation,
          coordinator: request.coordinator,
          session
        }
      };
      return { ...participant, boundSessionState: encodeActorSession(target) };
    })
  };
}

function encodeActorSession(target: ZLinkRemoteBoundSessionTarget | undefined): Buffer {
  if (target === undefined) return Buffer.alloc(0);
  return Buffer.from(
    JSON.stringify({
      version: ACTOR_SESSION_JOURNAL_VERSION,
      routerChannelId: target.routerChannelId,
      targetNodeRid: String(target.targetNodeRid),
      targetNodeRidHex: encodeRoutingIdStorageHex(target.targetNodeRid),
      spotId: String(target.spotId),
      sessionNodeRid:
        target.sessionNodeRid === undefined ? undefined : String(target.sessionNodeRid),
      sessionNodeRidHex:
        target.sessionNodeRid === undefined
          ? undefined
          : encodeRoutingIdStorageHex(target.sessionNodeRid),
      sessionRid: target.sessionRid === undefined ? undefined : String(target.sessionRid),
      sessionRidHex:
        target.sessionRid === undefined ? undefined : encodeRoutingIdStorageHex(target.sessionRid),
      sessionOwnerNodeGeneration: target.sessionOwnerNodeGeneration?.toString(),
      sessionOwnerId: target.sessionOwnerId,
      sessionOwnerLeaseGeneration: target.sessionOwnerLeaseGeneration?.toString(),
      bindingGeneration: target.bindingGeneration?.toString(),
      previousAuthorityOwnerGeneration: target.previousAuthorityOwnerGeneration?.toString(),
      previousOwnerLeaseGeneration: target.previousOwnerLeaseGeneration?.toString(),
      relocationSealId: target.relocationSealId,
      serviceWireRelocation:
        target.serviceWireRelocation === undefined
          ? undefined
          : {
              relocationHigh: target.serviceWireRelocation.relocation.high.toString(),
              relocationLow: target.serviceWireRelocation.relocation.low.toString(),
              coordinatorOwnerId: target.serviceWireRelocation.coordinator.ownerId,
              coordinatorLeaseGeneration:
                target.serviceWireRelocation.coordinator.leaseGeneration.toString(),
              coordinatorNodeRid: String(target.serviceWireRelocation.coordinator.nodeRid),
              coordinatorNodeRidHex: encodeRoutingIdStorageHex(
                target.serviceWireRelocation.coordinator.nodeRid
              ),
              coordinatorNodeGeneration:
                target.serviceWireRelocation.coordinator.nodeGeneration.toString(),
              expectedAuthorityStoreVersion:
                target.serviceWireRelocation.coordinator.expectedAuthorityStoreVersion,
              sessionOwnerNodeRid: String(target.serviceWireRelocation.session.sessionOwnerNodeRid),
              sessionOwnerNodeRidHex: encodeRoutingIdStorageHex(
                target.serviceWireRelocation.session.sessionOwnerNodeRid as RoutingId
              ),
              sessionOwnerNodeGeneration:
                target.serviceWireRelocation.session.sessionOwnerNodeGeneration.toString(),
              sessionOwnerId: target.serviceWireRelocation.session.sessionOwnerId,
              sessionOwnerLeaseGeneration:
                target.serviceWireRelocation.session.sessionOwnerLeaseGeneration.toString(),
              sessionRid: String(target.serviceWireRelocation.session.sessionRid),
              sessionRidHex: encodeRoutingIdStorageHex(
                target.serviceWireRelocation.session.sessionRid as RoutingId
              ),
              bindingGeneration: target.serviceWireRelocation.session.bindingGeneration.toString()
            }
    }),
    'utf8'
  );
}

function decodeActorSession(payload: Uint8Array): ZLinkRemoteBoundSessionTarget | undefined {
  if (payload.byteLength === 0) return undefined;
  const value = JSON.parse(Buffer.from(payload).toString('utf8')) as Record<string, unknown>;
  const optionalBigInt = (field: string) =>
    typeof value[field] === 'string' ? BigInt(value[field] as string) : undefined;
  if (
    value.version !== ACTOR_SESSION_JOURNAL_VERSION ||
    typeof value.routerChannelId !== 'string' ||
    typeof value.targetNodeRid !== 'string' ||
    typeof value.spotId !== 'string'
  ) {
    throw new TypeError('Actor relocation Session journal is invalid.');
  }
  const serviceWire = decodeActorSessionServiceWireFence(value.serviceWireRelocation);
  return {
    routerChannelId: value.routerChannelId,
    targetNodeRid: decodeRoutingId(value.targetNodeRid, value.targetNodeRidHex),
    spotId: value.spotId as RoutingId,
    ...(typeof value.sessionNodeRid === 'string'
      ? { sessionNodeRid: decodeRoutingId(value.sessionNodeRid, value.sessionNodeRidHex) }
      : {}),
    ...(typeof value.sessionRid === 'string'
      ? { sessionRid: decodeRoutingId(value.sessionRid, value.sessionRidHex) }
      : {}),
    ...(optionalBigInt('sessionOwnerNodeGeneration') === undefined
      ? {}
      : { sessionOwnerNodeGeneration: optionalBigInt('sessionOwnerNodeGeneration') }),
    ...(typeof value.sessionOwnerId === 'string' ? { sessionOwnerId: value.sessionOwnerId } : {}),
    ...(optionalBigInt('sessionOwnerLeaseGeneration') === undefined
      ? {}
      : { sessionOwnerLeaseGeneration: optionalBigInt('sessionOwnerLeaseGeneration') }),
    ...(optionalBigInt('bindingGeneration') === undefined
      ? {}
      : { bindingGeneration: optionalBigInt('bindingGeneration') }),
    ...(optionalBigInt('previousAuthorityOwnerGeneration') === undefined
      ? {}
      : { previousAuthorityOwnerGeneration: optionalBigInt('previousAuthorityOwnerGeneration') }),
    ...(optionalBigInt('previousOwnerLeaseGeneration') === undefined
      ? {}
      : { previousOwnerLeaseGeneration: optionalBigInt('previousOwnerLeaseGeneration') }),
    ...(typeof value.relocationSealId === 'string'
      ? { relocationSealId: value.relocationSealId }
      : {}),
    ...(serviceWire === undefined ? {} : { serviceWireRelocation: serviceWire })
  };
}

function decodeActorSessionServiceWireFence(
  input: unknown
): NonNullable<ZLinkRemoteBoundSessionTarget['serviceWireRelocation']> | undefined {
  if (input === undefined) return undefined;
  if (typeof input !== 'object' || input === null) {
    throw new TypeError('Actor relocation Session service-wire fence is invalid.');
  }
  const value = input as Record<string, unknown>;
  const text = (field: string) => {
    if (typeof value[field] !== 'string' || (value[field] as string).length === 0) {
      throw new TypeError(`Actor relocation Session service-wire '${field}' is invalid.`);
    }
    return value[field] as string;
  };
  const positive = (field: string) => {
    const parsed = BigInt(text(field));
    if (parsed <= 0n) {
      throw new TypeError(`Actor relocation Session service-wire '${field}' is invalid.`);
    }
    return parsed;
  };
  const ordinal = (field: string) => {
    const parsed = BigInt(text(field));
    if (parsed < 0n) {
      throw new TypeError(`Actor relocation Session service-wire '${field}' is invalid.`);
    }
    return parsed;
  };
  const relocation = {
    high: ordinal('relocationHigh'),
    low: ordinal('relocationLow')
  };
  if (relocation.high === 0n && relocation.low === 0n) {
    throw new TypeError('Actor relocation Session service-wire identity is zero.');
  }
  return {
    relocation,
    coordinator: {
      ownerId: text('coordinatorOwnerId'),
      leaseGeneration: positive('coordinatorLeaseGeneration'),
      nodeRid: decodeRoutingId(text('coordinatorNodeRid'), value.coordinatorNodeRidHex),
      nodeGeneration: positive('coordinatorNodeGeneration'),
      expectedAuthorityStoreVersion: text('expectedAuthorityStoreVersion')
    },
    session: {
      sessionOwnerNodeRid: decodeRoutingId(
        typeof value.sessionOwnerNodeRid === 'string' ? value.sessionOwnerNodeRid : '',
        value.sessionOwnerNodeRidHex
      ) as string,
      sessionOwnerNodeGeneration: positive('sessionOwnerNodeGeneration'),
      sessionOwnerId: text('sessionOwnerId'),
      sessionOwnerLeaseGeneration: positive('sessionOwnerLeaseGeneration'),
      sessionRid: decodeRoutingId(
        typeof value.sessionRid === 'string' ? value.sessionRid : '',
        value.sessionRidHex
      ) as string,
      bindingGeneration: positive('bindingGeneration')
    }
  };
}

function addCapacity(left: ZLinkCapacityVector, right: ZLinkCapacityVector): ZLinkCapacityVector {
  const spotType = left.spotType ?? right.spotType;
  if (
    left.spotType !== undefined &&
    right.spotType !== undefined &&
    (left.spotType.objectKind !== right.spotType.objectKind ||
      left.spotType.stableType !== right.spotType.stableType)
  ) {
    throw new Error('Relocation aggregate contains more than one Spot stable type.');
  }
  return {
    actors: left.actors + right.actors,
    spots: left.spots + right.spots,
    ...(spotType === undefined
      ? {}
      : {
          spotType: {
            ...spotType,
            count: (left.spotType?.count ?? 0) + (right.spotType?.count ?? 0)
          }
        })
  };
}

if (isStructuralGuardEnabled()) {
  const relocateActorJoin = ZLinkHostServiceRelocationRuntime.prototype.relocateActorJoin;
  ZLinkHostServiceRelocationRuntime.prototype.relocateActorJoin = function (
    this: ZLinkHostServiceRelocationRuntime,
    input: Parameters<ZLinkActorJoinRelocation['relocateActorJoin']>[0]
  ): ReturnType<ZLinkActorJoinRelocation['relocateActorJoin']> {
    return trackDiagnosticCompletion(
      relocateActorJoin.call(this, input),
      `relocation join actor:${input.state.actorId}`
    );
  };
}

function relocationReplyIdentity(
  relocationId: string,
  objectKey: string,
  source: ServiceWireRequestSourceFence,
  operation: ServiceMaintenanceReplyRelay['operation'],
  replyRouteId: bigint
): RelocationReplyIdentity {
  return {
    relocationId,
    objectKey,
    operationId:
      operation.high.toString(16).padStart(16, '0') + operation.low.toString(16).padStart(16, '0'),
    replyRouteId: replyRouteId.toString(),
    source: {
      ownerId: source.ownerId,
      leaseGeneration: source.leaseGeneration.toString(),
      nodeRid: encodeRoutingIdStorageHex(source.nodeRid),
      nodeGeneration: source.nodeGeneration.toString()
    }
  };
}

export function classifyPreReadyUnknownActorJoinFailure(error: unknown): ZLinkFrameworkErrorKind {
  const seen = new Set<unknown>();
  let frameworkFallback: ZLinkFrameworkErrorKind | undefined;
  let current: unknown = error;
  while (current !== undefined && current !== null && !seen.has(current)) {
    seen.add(current);
    if (current instanceof ZLinkBackendResultError) {
      if (current.operation === 'request') {
        return current.result === RequestResult.NotConnected ||
          current.result === RequestResult.NotFound
          ? ZLinkFrameworkErrorKind.Unavailable
          : ZLinkFrameworkErrorKind.DeadlineExceeded;
      }
      return current.result === SubmitResult.NotConnected ||
        current.result === SubmitResult.NotFound
        ? ZLinkFrameworkErrorKind.Unavailable
        : ZLinkFrameworkErrorKind.DeadlineExceeded;
    }
    if (current instanceof ZLinkFrameworkException && frameworkFallback === undefined) {
      frameworkFallback = current.kind;
    }
    current =
      typeof current === 'object' && 'cause' in current
        ? (current as { cause?: unknown }).cause
        : undefined;
  }
  return frameworkFallback === ZLinkFrameworkErrorKind.Unavailable
    ? ZLinkFrameworkErrorKind.Unavailable
    : ZLinkFrameworkErrorKind.DeadlineExceeded;
}

async function notifySourcePreservedActorJoinFailure(
  actorJoinProfile: Pick<
    SourceActorJoinProfile,
    'actor' | 'state' | 'operationId' | 'releaseClaim' | 'sourcePreservedNotified'
  >,
  failure: { readonly error: unknown } | undefined,
  diagnostic: (
    level: 'info' | 'warn',
    message: string,
    details: { readonly detail: { readonly actorId: string }; readonly error: unknown }
  ) => void,
  kind: ZLinkFrameworkErrorKind = ZLinkFrameworkErrorKind.DeadlineExceeded
): Promise<void> {
  actorJoinProfile.sourcePreservedNotified = true;
  try {
    if (!actorJoinProfile.state.canDeliverJoinCompletion(actorJoinProfile.actor)) return;
    if (failure !== undefined) {
      diagnostic('info', '[zlink.runtime.relocation.source_join_preserved_after_failure]', {
        detail: { actorId: actorJoinProfile.state.actorId },
        error: failure.error
      });
    }
    try {
      await actorJoinProfile.actor.onJoinCompleted?.({
        status: 'failed',
        operationId: actorJoinProfile.operationId,
        kind
      });
    } catch (callbackError) {
      diagnostic('warn', '[zlink.runtime.relocation.source_join_completion_failed]', {
        detail: { actorId: actorJoinProfile.state.actorId },
        error: callbackError
      });
    }
  } finally {
    actorJoinProfile.releaseClaim?.();
  }
}

function takeReplyRelayReservation(record: ReceiveRecord) {
  const taken = record.takeBoundSessionReservation?.();
  if (taken !== undefined) return taken;
  const pending = record.serviceIngress?.boundSessionReservation;
  if (record.serviceIngress !== undefined && pending !== undefined) {
    record.serviceIngress.boundSessionReservation = undefined;
  }
  return pending;
}
