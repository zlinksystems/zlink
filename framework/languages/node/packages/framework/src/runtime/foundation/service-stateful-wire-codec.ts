import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import { zlink } from '../protocol/generated/service-wire-v1';
import type { ServiceMetadataWire } from './service-metadata-codec';
import {
  decodeServiceWireFields,
  encodeServiceRecord,
  encodeServiceWireMessageWithFieldBytes,
  receivedServiceWireBytes,
  serviceApplicationPayload,
  validateServiceWireMessage,
  type ServiceWireValue,
  type RequiredServiceWireFields
} from './service-wire-protobuf';
import { BOUNDS, COMMANDS } from '../protocol/generated/service_wire_validator.generated';

import type {
  ServiceActorRef,
  ServiceSessionBinding,
  ServiceSpotRef
} from './service-stateful-registry';
import {
  fromWireFailureCode,
  fromWireTerminalResult,
  serviceWireCase,
  toWireFailureCode,
  toWireTerminalResult,
  ServiceWireCommand
} from './service-wire-constants';
import { OperationKind } from './service-runtime-contracts';
import { ServiceWireProtocolError, type ServiceApplicationPayload } from './service-wire-m6a-codec';

type GeneratedActorCreate49 =
  RequiredServiceWireFields<zlink.framework.service.v1.ActorCreate.$Properties>;
type GeneratedUserSpotCreate47 =
  RequiredServiceWireFields<zlink.framework.service.v1.UserSpotCreate.$Properties>;
type GeneratedUserSpotClose48 =
  RequiredServiceWireFields<zlink.framework.service.v1.UserSpotClose.$Properties>;
type GeneratedCoordinatorFence =
  RequiredServiceWireFields<zlink.framework.service.v1.RelocationCoordinatorFence.$Properties>;
type GeneratedRequestSourceFence =
  RequiredServiceWireFields<zlink.framework.service.v1.RequestSourceFence.$Properties>;
type GeneratedTargetFence =
  RequiredServiceWireFields<zlink.framework.service.v1.RelocationTargetFence.$Properties>;
type GeneratedRouteFence =
  RequiredServiceWireFields<zlink.framework.service.v1.ActorRouteFence.$Properties>;

export const M6bServiceWireCommand = ServiceWireCommand;

const boundSessionReplacedCommand = serviceWireCase(COMMANDS.bound_session_replaced);
const relocationPrepareCommand = serviceWireCase(COMMANDS.relocation_prepare);
const relocationReadyCommand = serviceWireCase(COMMANDS.relocation_ready);
const relocationFailedCommand = serviceWireCase(COMMANDS.relocation_failed);
const relocationDataCommand = serviceWireCase(COMMANDS.relocation_data);
const sessionRelocationSealCommand = serviceWireCase(COMMANDS.session_relocation_seal);
const instanceSpotFollowCommand = serviceWireCase(COMMANDS.instance_spot_follow);
const logicalMulticastCommand = serviceWireCase(COMMANDS.logical_multicast);
const actorDestroyCommand = serviceWireCase(COMMANDS.actor_destroy);
const actorJoinCommand = serviceWireCase(COMMANDS.actor_join);
const boundSessionSendCommand = serviceWireCase(COMMANDS.bound_session_send);
const boundSessionBindCommand = serviceWireCase(COMMANDS.bound_session_bind);
const boundSessionCloseCommand = serviceWireCase(COMMANDS.bound_session_close);
const boundSessionUnboundCommand = serviceWireCase(COMMANDS.bound_session_unbound);
const sessionRelocationSealedCommand = serviceWireCase(COMMANDS.session_relocation_sealed);
const sessionRelocationRouteCommand = serviceWireCase(COMMANDS.session_relocation_route);
const instanceSpotCommand = serviceWireCase(COMMANDS.instance_spot);
const userSpotCreateCommand = serviceWireCase(COMMANDS.user_spot_create);
const actorCreateCommand = serviceWireCase(COMMANDS.actor_create);
const userSpotCloseCommand = serviceWireCase(COMMANDS.user_spot_close);
const messageFollowCommand = serviceWireCase(COMMANDS.message_follow);
const replyCommand = serviceWireCase(COMMANDS.reply);
const relocationCutoverCommand = serviceWireCase(COMMANDS.relocation_cutover);
const relocationStateCommand = serviceWireCase(COMMANDS.relocation_state);
const replyRelayCommand = serviceWireCase(COMMANDS.reply_relay);
const replyRelayAckCommand = serviceWireCase(COMMANDS.reply_relay_ack);

export interface ServiceWireOperationId {
  readonly high: bigint;
  readonly low: bigint;
}

export interface ServiceWireRelocationCoordinatorFence {
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
  readonly expectedAuthorityStoreVersion: string;
}

export interface ServiceWireRequestSourceFence {
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
}

export interface ServiceMaintenanceReplyRelay {
  readonly relocation: ServiceWireOperationId;
  readonly targetAttemptGeneration: bigint;
  readonly coordinator: ServiceWireRelocationCoordinatorFence;
  readonly operation: ServiceWireOperationId;
  readonly replyRouteId: bigint;
  readonly participantId: bigint;
  readonly sequence: bigint;
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly payload?: {
    readonly packetName: string;
    readonly contentType: string;
    readonly bytes: Uint8Array;
  };
}

export interface ServiceMaintenanceReplyRelayAck {
  readonly relocation: ServiceWireOperationId;
  readonly coordinator: ServiceWireRelocationCoordinatorFence;
  readonly operation: ServiceWireOperationId;
  readonly replyRouteId: bigint;
  readonly requestSource: ServiceWireRequestSourceFence;
  readonly status: 'terminalReceived' | 'alreadyTerminal';
}

export type ServiceWireRelocationRole = 'source' | 'target' | 'coordinator';

export interface ServiceWireRelocationTarget {
  readonly nodeRid: string;
  readonly nodeGeneration: bigint;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
}

export type ServiceWireRelocationObject =
  | {
      readonly kind: 'actor';
      readonly actorId: string;
      readonly objectGeneration: bigint;
      readonly expectedAuthorityOwnerGeneration: bigint;
    }
  | {
      readonly kind: 'userSpot';
      readonly spotId: string;
      readonly objectGeneration: bigint;
      readonly expectedAuthorityOwnerGeneration: bigint;
    }
  | {
      readonly kind: 'instanceSpot';
      readonly stableType: string;
      readonly spotId: string;
      readonly objectGeneration: bigint;
    };

export const RELOCATION_PAYLOAD_CHUNK_COUNT_MAX = BOUNDS.relocationChunkCount;
export { RELOCATION_STATE_CHUNK_DATA_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';

interface ServiceWireRelocationBase {
  readonly relocation: ServiceWireOperationId;
  readonly targetAttemptGeneration: bigint;
  readonly coordinator: ServiceWireRelocationCoordinatorFence;
}

export interface ServiceMaintenanceRelocationPrepare extends ServiceWireRelocationBase {
  readonly kind: 'prepare';
  readonly deadlineUnixMs: bigint;
  readonly target: ServiceWireRelocationTarget;
  readonly initiatorRole: ServiceWireRelocationRole;
  readonly object: ServiceWireRelocationObject;
  readonly sourceNodeRid: string;
  readonly sourceNodeGeneration: bigint;
  /** Total encoded byte length of the directly transferred relocation payload. */
  readonly payloadTotalLength: bigint;
  /** Number of relocationState chunks that carry the payload. */
  readonly payloadChunkCount: number;
  /** CRC-32C (Castagnoli) over the fully assembled payload bytes. */
  readonly payloadChecksumCrc32c: number;
  readonly applicationVersion: bigint;
}

export interface ServiceMaintenanceRelocationReady extends ServiceWireRelocationBase {
  readonly kind: 'ready';
  readonly target: ServiceWireRelocationTarget;
  readonly object: ServiceWireRelocationObject;
  readonly senderRole: ServiceWireRelocationRole;
}

/** Explicit target-side pre-cutover relocation failure (command 53). */
export interface ServiceMaintenanceRelocationFailed extends ServiceWireRelocationBase {
  readonly kind: 'failed';
  readonly target: ServiceWireRelocationTarget;
  readonly object: ServiceWireRelocationObject;
  readonly senderRole: ServiceWireRelocationRole;
  readonly failureCode: number;
}

export interface ServiceWireSavedWorkAttachment {
  readonly message: ServiceWireValue;
  readonly metadataEncodedBytes: number;
}

export interface ServiceWireFrozenRecord {
  readonly boundSession?: ServiceBoundSessionSource;
  readonly source: ServiceWireRequestSourceFence;
  readonly messageFollowHopCount?: number;
  readonly operationId: ServiceWireOperationId;
  readonly operationKind: number;
  readonly replyRouteId?: bigint;
  /** Decoded routing/application body used by the target temporary queue owner. */
  readonly target?:
    | {
        readonly kind: 'spot';
        readonly spotId: string;
        readonly generation: bigint;
        readonly targetNodeRid: string;
        readonly targetNodeGeneration: bigint;
        readonly authorityOwnerGeneration: bigint;
        readonly ownerLeaseGeneration: bigint;
      }
    | {
        readonly kind: 'actor';
        readonly actorId: string;
        readonly generation: bigint;
        readonly targetNodeRid: string;
        readonly targetNodeGeneration: bigint;
        readonly authorityOwnerGeneration: bigint;
        readonly ownerLeaseGeneration: bigint;
      };
  readonly applicationPayload?: NonNullable<ServiceMaintenanceReplyRelay['payload']>;
  readonly instanceSpot?: ServiceReadyInstanceRecord;
  readonly publish?: { readonly channelName: string; readonly topic: string };
  readonly sourceSpotId?: string;
  readonly metadataFrame?: ServiceMetadataWire;
  readonly wire: ServiceWireValue;
  /** Exact protobuf FrozenRecord body from the sender. */
  readonly recordBytes?: Uint8Array;
  readonly rawPayload?: Uint8Array;
  readonly attachment?: ServiceWireSavedWorkAttachment;
}

export interface ServiceMaintenanceRelocationData extends ServiceWireRelocationBase {
  readonly kind: 'data';
  readonly senderRole: ServiceWireRelocationRole;
  readonly object: ServiceWireRelocationObject;
  readonly frozenRecord: ServiceWireFrozenRecord;
}

export interface ServiceMaintenanceRelocationCutover extends ServiceWireRelocationBase {
  readonly kind: 'cutover';
  readonly senderRole: ServiceWireRelocationRole;
  readonly object: ServiceWireRelocationObject;
  /** Number of boundary relay records sent before this cutover. */
  readonly boundaryRecordCount: bigint;
  /** CRC-32C over the concatenated canonical bytes of those relay records. */
  readonly boundaryChecksumCrc32c: number;
}

/** One relocation payload chunk (command 52), sent one-way on the ordered connection. */
export interface ServiceMaintenanceRelocationState extends ServiceWireRelocationBase {
  readonly kind: 'state';
  readonly senderRole: ServiceWireRelocationRole;
  readonly object: ServiceWireRelocationObject;
  readonly chunkOrdinal: number;
  readonly chunkData: Uint8Array;
}

export type ServiceMaintenanceRelocationControl =
  | ServiceMaintenanceRelocationPrepare
  | ServiceMaintenanceRelocationReady
  | ServiceMaintenanceRelocationFailed
  | ServiceMaintenanceRelocationData
  | ServiceMaintenanceRelocationCutover
  | ServiceMaintenanceRelocationState;

export interface ServiceSpotRouteFence {
  readonly spot: ServiceSpotRef;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  /** Schema spot-route-fence expectedOwnerLeaseGeneration. */
  readonly ownerLeaseGeneration: bigint;
}

export interface ServiceDirectSpotRouteFence extends ServiceSpotRouteFence {
  readonly ownerLeaseGeneration: bigint;
  readonly storeVersion: string;
}

export interface ServiceActorRouteFence {
  readonly actor: ServiceActorRef;
  readonly targetNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerLeaseGeneration: bigint;
}

/**
 * The authority fence carried by a bound-session replacement notice.  This
 * command is deliberately separate from the legacy Actor message fence: the
 * receiver validates the transport source against this authority target and
 * must not resolve a local Actor object for the retired session.
 */
export interface ServiceBoundSessionActorAuthority {
  readonly actor: ServiceActorRef;
  readonly targetNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerLeaseGeneration: bigint;
}

export interface ServiceSessionRelocationOwnerFence {
  readonly sessionOwnerNodeRid: string;
  readonly sessionOwnerNodeGeneration: bigint;
  readonly sessionOwnerId: string;
  readonly sessionOwnerLeaseGeneration: bigint;
  readonly sessionRid: string;
  readonly bindingGeneration: bigint;
}

export interface ServiceSessionRelocationSeal {
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly relocation: ServiceWireOperationId;
  readonly coordinator: ServiceWireRelocationCoordinatorFence;
  readonly senderRole: 'source' | 'coordinator';
  readonly actor: ServiceBoundSessionActorAuthority;
  readonly session: ServiceSessionRelocationOwnerFence;
}

export interface ServiceSessionRelocationSealed {
  readonly sealResult: 'sealed' | 'bindingAbsent';
  readonly relocation: ServiceWireOperationId;
  readonly coordinator: ServiceWireRelocationCoordinatorFence;
  readonly actor: ServiceBoundSessionActorAuthority;
  readonly session: ServiceSessionRelocationOwnerFence;
}

export type ServiceSessionRelocationRoute =
  | {
      readonly relocation: ServiceWireOperationId;
      readonly coordinator: ServiceWireRelocationCoordinatorFence;
      readonly senderRole: 'target' | 'coordinator';
      readonly actor: ServiceActorRef;
      readonly session: ServiceSessionRelocationOwnerFence;
      readonly route: {
        readonly action: 'commit';
        readonly previousAuthorityOwnerGeneration: bigint;
        readonly targetAuthorityOwnerGeneration: bigint;
        readonly targetNodeRid: string;
        readonly targetNodeGeneration: bigint;
        readonly targetOwnerLeaseGeneration: bigint;
      };
    }
  | {
      readonly relocation: ServiceWireOperationId;
      readonly coordinator: ServiceWireRelocationCoordinatorFence;
      readonly senderRole: 'source' | 'coordinator';
      readonly actor: ServiceActorRef;
      readonly session: ServiceSessionRelocationOwnerFence;
      readonly route: {
        readonly action: 'abort';
        readonly currentAuthorityOwnerGeneration: bigint;
      };
    };

export function serviceSessionRelocationIdentityKey(
  value:
    ServiceSessionRelocationSeal | ServiceSessionRelocationSealed | ServiceSessionRelocationRoute
): string {
  const actor = 'targetNodeGeneration' in value.actor ? value.actor.actor : value.actor;
  // Session–Actor binding §8.3: all original fields are checked against the
  // recorded request; only relocation identity and ActorId select the record.
  return JSON.stringify([
    value.relocation.high.toString(),
    value.relocation.low.toString(),
    actor.actorId
  ]);
}

function toGeneratedRoutingId(value: string): Uint8Array {
  return Buffer.from(encodeRoutingIdStorageHex(value), 'hex');
}

function fromGeneratedRoutingId(value: Uint8Array): string {
  const bytes = payloadBuffer(value);
  return decodeRoutingId(bytes.toString('utf8'), bytes.toString('hex'));
}

function toGeneratedUserSpotCreate(
  value: Omit<ServiceUserSpotCreateRecord, 'kind'>
): GeneratedUserSpotCreate47 {
  return {
    correlation: value.correlation,
    operation: value.operation,
    sourceNodeRid: toGeneratedRoutingId(value.sourceNodeRid),
    sourceNodeGeneration: value.sourceNodeGeneration,
    spotId: value.spotId,
    stableType: value.stableType,
    deadlineUnixMs: value.deadlineUnixMs,
    targetNodeRid: toGeneratedRoutingId(value.targetNodeRid),
    targetNodeGeneration: value.targetNodeGeneration,
    payloadDescriptor: value.payloadDescriptor
  };
}

function fromGeneratedUserSpotCreate(
  value: GeneratedUserSpotCreate47
): ServiceUserSpotCreateRecord {
  return {
    kind: 'userSpotCreate',
    correlation: value.correlation,
    operation: value.operation,
    sourceNodeRid: fromGeneratedRoutingId(value.sourceNodeRid),
    sourceNodeGeneration: value.sourceNodeGeneration,
    spotId: value.spotId,
    stableType: value.stableType,
    deadlineUnixMs: value.deadlineUnixMs,
    targetNodeRid: fromGeneratedRoutingId(value.targetNodeRid),
    targetNodeGeneration: value.targetNodeGeneration,
    payloadDescriptor: value.payloadDescriptor
  };
}

function toGeneratedUserSpotClose(
  value: Omit<ServiceUserSpotCloseRecord, 'kind'>
): GeneratedUserSpotClose48 {
  return {
    ...value,
    sourceNodeRid: toGeneratedRoutingId(value.sourceNodeRid),
    target: {
      spotId: value.target.spotId,
      spotObjectGeneration: value.target.objectGeneration,
      targetNodeRid: toGeneratedRoutingId(value.target.targetNodeRid),
      targetNodeGeneration: value.target.targetNodeGeneration,
      expectedAuthorityOwnerGeneration: value.target.authorityOwnerGeneration,
      expectedStoreVersion: value.target.expectedStoreVersion
    }
  };
}

function fromGeneratedUserSpotClose(value: GeneratedUserSpotClose48): ServiceUserSpotCloseRecord {
  return {
    kind: 'userSpotClose',
    correlation: value.correlation,
    operation: value.operation,
    sourceNodeRid: fromGeneratedRoutingId(value.sourceNodeRid),
    sourceNodeGeneration: value.sourceNodeGeneration,
    target: {
      spotId: value.target.spotId,
      objectGeneration: value.target.spotObjectGeneration,
      targetNodeRid: fromGeneratedRoutingId(value.target.targetNodeRid),
      targetNodeGeneration: value.target.targetNodeGeneration,
      authorityOwnerGeneration: value.target.expectedAuthorityOwnerGeneration,
      expectedStoreVersion: value.target.expectedStoreVersion
    },
    deadlineUnixMs: value.deadlineUnixMs
  };
}

function toGeneratedActorCreate(
  value: Omit<ServiceActorCreateRecord, 'kind'>
): GeneratedActorCreate49 {
  return {
    correlation: value.correlation,
    operation: value.operation,
    sourceNodeRid: toGeneratedRoutingId(value.sourceNodeRid),
    sourceNodeGeneration: value.sourceNodeGeneration,
    actorId: value.actorId,
    stableType: value.stableType,
    deadlineUnixMs: value.deadlineUnixMs,
    targetNodeRid: toGeneratedRoutingId(value.targetNodeRid),
    targetNodeGeneration: value.targetNodeGeneration,
    payloadDescriptor: value.payloadDescriptor
  };
}

function fromGeneratedActorCreate(value: GeneratedActorCreate49): ServiceActorCreateRecord {
  return {
    kind: 'actorCreate',
    correlation: value.correlation,
    operation: value.operation,
    sourceNodeRid: fromGeneratedRoutingId(value.sourceNodeRid),
    sourceNodeGeneration: value.sourceNodeGeneration,
    actorId: value.actorId,
    stableType: value.stableType,
    deadlineUnixMs: value.deadlineUnixMs,
    targetNodeRid: fromGeneratedRoutingId(value.targetNodeRid),
    targetNodeGeneration: value.targetNodeGeneration,
    payloadDescriptor: value.payloadDescriptor
  };
}

function toGeneratedCoordinatorFence(
  value: ServiceWireRelocationCoordinatorFence
): GeneratedCoordinatorFence {
  return {
    coordinatorOwnerId: value.ownerId,
    coordinatorLeaseGeneration: value.leaseGeneration,
    coordinatorNodeRid: toGeneratedRoutingId(value.nodeRid),
    coordinatorNodeGeneration: value.nodeGeneration,
    expectedAuthorityStoreVersion: value.expectedAuthorityStoreVersion
  };
}

function fromGeneratedCoordinatorFence(
  value: GeneratedCoordinatorFence
): ServiceWireRelocationCoordinatorFence {
  return {
    ownerId: value.coordinatorOwnerId,
    leaseGeneration: value.coordinatorLeaseGeneration,
    nodeRid: fromGeneratedRoutingId(value.coordinatorNodeRid),
    nodeGeneration: value.coordinatorNodeGeneration,
    expectedAuthorityStoreVersion: value.expectedAuthorityStoreVersion
  };
}

function toGeneratedTargetFence(value: ServiceWireRelocationTarget): GeneratedTargetFence {
  return {
    targetNodeRid: toGeneratedRoutingId(value.nodeRid),
    targetNodeGeneration: value.nodeGeneration,
    targetOwnerId: value.ownerId,
    targetOwnerLeaseGeneration: value.ownerLeaseGeneration
  };
}

function fromGeneratedTargetFence(value: GeneratedTargetFence): ServiceWireRelocationTarget {
  return {
    nodeRid: fromGeneratedRoutingId(value.targetNodeRid),
    nodeGeneration: value.targetNodeGeneration,
    ownerId: value.targetOwnerId,
    ownerLeaseGeneration: value.targetOwnerLeaseGeneration
  };
}

function toGeneratedRequestSourceFence(
  value: ServiceWireRequestSourceFence
): GeneratedRequestSourceFence {
  return {
    sourceOwnerId: value.ownerId,
    sourceOwnerLeaseGeneration: value.leaseGeneration,
    sourceNodeRid: toGeneratedRoutingId(value.nodeRid),
    sourceNodeGeneration: value.nodeGeneration
  };
}

function fromGeneratedRequestSourceFence(
  value: GeneratedRequestSourceFence
): ServiceWireRequestSourceFence {
  return {
    ownerId: value.sourceOwnerId,
    leaseGeneration: value.sourceOwnerLeaseGeneration,
    nodeRid: fromGeneratedRoutingId(value.sourceNodeRid),
    nodeGeneration: value.sourceNodeGeneration
  };
}

function toGeneratedRouteFence(value: ServiceBoundSessionActorAuthority): GeneratedRouteFence {
  return {
    actorId: value.actor.actorId,
    actorObjectGeneration: value.actor.generation,
    targetNodeRid: toGeneratedRoutingId(value.actor.nodeRid),
    targetNodeGeneration: value.targetNodeGeneration,
    expectedAuthorityOwnerGeneration: value.authorityOwnerGeneration,
    expectedOwnerLeaseGeneration: value.ownerLeaseGeneration
  };
}

function fromGeneratedRouteFence(value: GeneratedRouteFence): ServiceBoundSessionActorAuthority {
  return {
    actor: {
      actorId: value.actorId,
      generation: value.actorObjectGeneration,
      nodeRid: fromGeneratedRoutingId(value.targetNodeRid)
    },
    targetNodeGeneration: value.targetNodeGeneration,
    authorityOwnerGeneration: value.expectedAuthorityOwnerGeneration,
    ownerLeaseGeneration: value.expectedOwnerLeaseGeneration
  };
}

function toGeneratedSessionOwnerFence(value: ServiceSessionRelocationOwnerFence) {
  return {
    sessionOwnerNodeRid: toGeneratedRoutingId(value.sessionOwnerNodeRid),
    sessionOwnerNodeGeneration: value.sessionOwnerNodeGeneration,
    sessionOwnerId: value.sessionOwnerId,
    sessionOwnerLeaseGeneration: value.sessionOwnerLeaseGeneration,
    sessionRid: toGeneratedRoutingId(value.sessionRid),
    bindingGeneration: value.bindingGeneration
  };
}

function fromGeneratedSessionOwnerFence(value: {
  readonly sessionOwnerNodeRid: Uint8Array;
  readonly sessionOwnerNodeGeneration: bigint;
  readonly sessionOwnerId: string;
  readonly sessionOwnerLeaseGeneration: bigint;
  readonly sessionRid: Uint8Array;
  readonly bindingGeneration: bigint;
}): ServiceSessionRelocationOwnerFence {
  return {
    sessionOwnerNodeRid: fromGeneratedRoutingId(value.sessionOwnerNodeRid),
    sessionOwnerNodeGeneration: value.sessionOwnerNodeGeneration,
    sessionOwnerId: value.sessionOwnerId,
    sessionOwnerLeaseGeneration: value.sessionOwnerLeaseGeneration,
    sessionRid: fromGeneratedRoutingId(value.sessionRid),
    bindingGeneration: value.bindingGeneration
  };
}

function toGeneratedRelocationBase(value: ServiceWireRelocationBase) {
  return {
    relocation: value.relocation,
    targetAttemptGeneration: value.targetAttemptGeneration,
    coordinator: toGeneratedCoordinatorFence(value.coordinator)
  };
}

export interface ServiceRetiredBoundSessionRouteFence {
  readonly sessionOwnerNodeRid: string;
  readonly sessionOwnerNodeGeneration: bigint;
  readonly sessionOwnerId: string;
  readonly sessionOwnerLeaseGeneration: bigint;
  readonly sessionRid: string;
  readonly retiredBindingGeneration: bigint;
}

export interface ServiceBoundSessionSource {
  /** The requesting Session signals when the terminal has entered STREAM submission. */
  readonly submitted?: Promise<void>;
  readonly sessionRid: string;
  readonly bindingGeneration: bigint;
  readonly sequence: bigint;
}

export interface ServiceInstanceRouteFence {
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly targetSpotId: string;
  readonly objectGeneration: bigint;
  readonly ownerId: string;
  readonly authorityOwnerGeneration: bigint;
  readonly leaseGeneration: bigint;
  readonly storeVersion: string;
}

export interface ServiceInstanceActivationTarget {
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly targetSpotId: string;
  readonly stableType: string;
  readonly descriptorVersion: string;
}

export interface ServiceInstanceColdActivationTarget extends ServiceInstanceActivationTarget {
  readonly targetMeshName: string;
}

/** Shared packet name of Actor and User Spot creation requests (wire protocol §7). */
export const CREATION_REQUEST_PACKET_NAME = 'ZLinkFrameworkCreationRequest';

export interface ServiceCreationPayloadDescriptor {
  readonly packetName: string;
  readonly contentType: string;
}

export interface ServiceUserSpotCreateRecord {
  readonly kind: 'userSpotCreate';
  readonly correlation: bigint;
  readonly operation: { readonly high: bigint; readonly low: bigint };
  readonly sourceNodeRid: string;
  readonly sourceNodeGeneration: bigint;
  readonly spotId: string;
  readonly stableType: string;
  readonly deadlineUnixMs: bigint;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly payloadDescriptor: ServiceCreationPayloadDescriptor;
}

export interface ServiceActorCreateRecord {
  readonly kind: 'actorCreate';
  readonly correlation: bigint;
  readonly operation: { readonly high: bigint; readonly low: bigint };
  readonly sourceNodeRid: string;
  readonly sourceNodeGeneration: bigint;
  readonly actorId: string;
  readonly stableType: string;
  readonly deadlineUnixMs: bigint;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly payloadDescriptor: ServiceCreationPayloadDescriptor;
}

export interface ServiceUserSpotCloseRecord {
  readonly kind: 'userSpotClose';
  readonly correlation: bigint;
  readonly operation: { readonly high: bigint; readonly low: bigint };
  readonly sourceNodeRid: string;
  readonly sourceNodeGeneration: bigint;
  readonly target: {
    readonly spotId: string;
    readonly objectGeneration: bigint;
    readonly targetNodeRid: string;
    readonly targetNodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly expectedStoreVersion: string;
  };
  readonly deadlineUnixMs: bigint;
}

export type ServiceMessageFollowRoute =
  | {
      readonly kind: 'actor';
      readonly actor: ServiceActorRef;
      readonly targetNodeRid: string;
      readonly targetNodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    }
  | {
      readonly kind: 'spot';
      readonly spot: ServiceSpotRef;
      readonly targetNodeRid: string;
      readonly targetNodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    };

export interface ServiceMessageFollowRecord {
  readonly kind: 'messageFollow';
  readonly source: ServiceMessageFollowRoute;
  readonly target: ServiceMessageFollowRoute;
  readonly hopCount: number;
  readonly queuedMessages: number;
  readonly queuedBytes: number;
  readonly originalOperation: ServiceWireOperationId;
  readonly originalReplyRouteId: bigint;
}

export type ServiceBoundSessionTransition =
  | { readonly state: 'active'; readonly generation: bigint }
  | { readonly state: 'tombstone'; readonly retiredGeneration: bigint };

export interface ServiceInstanceSpotFollowSource {
  readonly sourceNodeGeneration: bigint;
  readonly sourceNodeRid: string;
  readonly sourceSpotId?: string;
}

export type ServiceStatefulWireRecord =
  | {
      readonly kind: 'spotSend' | 'spotRequest';
      readonly correlation?: bigint;
      readonly operation: ServiceWireOperationId;
      readonly messageFollowHopCount: number;
      readonly sourceSpotId: string;
      readonly target: ServiceSpotRouteFence;
    }
  | {
      readonly kind: 'logicalMulticast';
      readonly channelName: string;
      readonly topic: string;
      readonly sourceSpotId: string;
    }
  | {
      readonly kind: 'actorSend' | 'actorRequest';
      readonly deadlineUnixMs?: bigint;
      readonly correlation?: bigint;
      readonly operation: ServiceWireOperationId;
      readonly messageFollowHopCount: number;
      readonly sourceActor?: ServiceActorRef;
      readonly target: ServiceActorRouteFence;
      readonly boundSession?: ServiceBoundSessionSource;
    }
  | {
      readonly kind: 'actorDestroy';
      readonly correlation: bigint;
      readonly actor: ServiceActorRouteFence;
    }
  | {
      readonly kind: 'actorJoin';
      readonly correlation: bigint;
      readonly actor: ServiceActorRouteFence;
      readonly entry: boolean;
      readonly target: ServiceSpotRouteFence;
    }
  | {
      readonly kind: 'boundSessionReply';
      readonly operation: ServiceWireOperationId;
      readonly bindingGeneration: bigint;
      readonly sequence: bigint;
      readonly terminalResult: number;
      readonly failureCode: number;
    }
  | {
      readonly kind: 'boundSessionSend';
      readonly actor: ServiceActorRouteFence;
      readonly expectedBindingGeneration: bigint;
      readonly channel?: number;
    }
  | {
      readonly kind: 'boundSessionBind';
      readonly correlation: bigint;
      readonly actor: ServiceActorRouteFence;
      readonly sessionRid: string;
      readonly binding: ServiceBoundSessionTransition;
    }
  | {
      readonly kind: 'boundSessionClose';
      readonly correlation: bigint;
      readonly actor: { readonly actorId: string; readonly generation: bigint };
      readonly session: ServiceRetiredBoundSessionRouteFence;
    }
  | {
      readonly kind: 'boundSessionUnbound';
      readonly actor: { readonly actorId: string; readonly generation: bigint };
      readonly session: ServiceRetiredBoundSessionRouteFence;
    }
  | {
      readonly kind: 'boundSessionReplaced';
      readonly actorAuthority: ServiceBoundSessionActorAuthority;
      readonly retiredSession: ServiceRetiredBoundSessionRouteFence;
    }
  | {
      readonly kind: 'instanceSpot';
      readonly activation: 'ready';
      readonly instanceIntent: boolean;
      readonly route: ServiceInstanceRouteFence;
      readonly sourceNodeGeneration: bigint;
      readonly sourceNodeRid: string;
      readonly sourceSpotId?: string;
      readonly operationKind: 'send' | 'request';
      readonly operation: { readonly high: bigint; readonly low: bigint };
      readonly replyRouteId?: bigint;
    }
  | {
      readonly kind: 'instanceSpot';
      readonly activation: 'missing';
      readonly target: ServiceInstanceColdActivationTarget;
      readonly sourceNodeGeneration: bigint;
      readonly sourceNodeRid: string;
      readonly sourceSpotId?: string;
      readonly operationKind: 'send' | 'request';
      readonly operation: { readonly high: bigint; readonly low: bigint };
      readonly deadlineUnixMs: bigint;
      readonly replyRouteId?: bigint;
    }
  | (ServiceInstanceSpotFollowSource & {
      readonly kind: 'instanceSpotFollow';
      readonly target: ServiceSpotRouteFence;
      readonly messageFollowHopCount: number;
    })
  | ServiceUserSpotCreateRecord
  | ServiceUserSpotCloseRecord
  | ServiceActorCreateRecord
  | ServiceMessageFollowRecord;

export type ServiceStatefulReplyTail =
  | { readonly kind: 'boundSessionReplied' }
  | {
      readonly kind: 'actorJoin';
      readonly joinResult: 0 | 1;
      readonly spot?: ServiceSpotRef;
      readonly membershipEpoch?: bigint;
      /** Target's advertised valid receive chunk cap. 0 = not advertised (accepted only). */
      readonly receiveChunkLimitBytes?: number;
    }
  | {
      readonly kind: 'streamBind';
      readonly bindingGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
    }
  | {
      readonly kind: 'streamBindRejected';
      readonly rejectionMessage: string;
    }
  | {
      readonly kind: 'userSpotCreate';
      readonly createResult: 'existing' | 'created' | 'rejected';
      readonly spotId: string;
      readonly objectGeneration: bigint;
    }
  | {
      readonly kind: 'userSpotClose';
      readonly closed: boolean;
    }
  | {
      readonly kind: 'actorCreate';
      readonly createResult: 'existing' | 'created' | 'rejected';
      readonly actor?: ServiceActorRef & { readonly nodeRid: string };
    };

export interface ServiceStatefulReply {
  readonly correlation: bigint;
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly tail?: ServiceStatefulReplyTail;
}

function generatedSpotFence(target: ServiceSpotRouteFence) {
  return {
    spotId: target.spot.spotId,
    spotObjectGeneration: target.spot.generation,
    targetNodeRid: toGeneratedRoutingId(target.targetNodeRid),
    targetNodeGeneration: target.targetNodeGeneration,
    expectedAuthorityOwnerGeneration: target.authorityOwnerGeneration,
    expectedOwnerLeaseGeneration: target.ownerLeaseGeneration
  };
}

function fromGeneratedSpotFence(
  target: ReturnType<typeof generatedSpotFence>
): ServiceSpotRouteFence {
  return {
    spot: { spotId: target.spotId, generation: target.spotObjectGeneration },
    targetNodeRid: fromGeneratedRoutingId(target.targetNodeRid),
    targetNodeGeneration: target.targetNodeGeneration,
    authorityOwnerGeneration: target.expectedAuthorityOwnerGeneration,
    ownerLeaseGeneration: target.expectedOwnerLeaseGeneration
  };
}

function generatedActorFence(target: ServiceActorRouteFence) {
  return {
    actorId: target.actor.actorId,
    actorObjectGeneration: target.actor.generation,
    targetNodeRid: toGeneratedRoutingId(target.actor.nodeRid),
    targetNodeGeneration: target.targetNodeGeneration,
    expectedAuthorityOwnerGeneration: target.authorityOwnerGeneration,
    expectedOwnerLeaseGeneration: target.ownerLeaseGeneration
  };
}

function fromGeneratedActorFence(
  target: ReturnType<typeof generatedActorFence>
): ServiceActorRouteFence {
  return {
    actor: {
      actorId: target.actorId,
      generation: target.actorObjectGeneration,
      nodeRid: fromGeneratedRoutingId(target.targetNodeRid)
    },
    targetNodeGeneration: target.targetNodeGeneration,
    authorityOwnerGeneration: target.expectedAuthorityOwnerGeneration,
    ownerLeaseGeneration: target.expectedOwnerLeaseGeneration
  };
}

export function encodeInstanceSpotFollow(
  source: ServiceInstanceSpotFollowSource,
  target: ServiceSpotRouteFence,
  messageFollowHopCount: number,
  payload: ServiceApplicationPayload,
  metadataFrame?: ServiceMetadataWire
): readonly Buffer[] {
  return [
    encodeServiceRecord(instanceSpotFollowCommand, {
      sourceNodeGeneration: source.sourceNodeGeneration,
      sourceNodeRid: toGeneratedRoutingId(source.sourceNodeRid),
      sourceSpotId: source.sourceSpotId,
      messageFollowHopCount,
      targetSpot: generatedSpotFence(target),
      metadata: metadataFrame,
      payloadDescriptor: { packetName: payload.packetName, contentType: payload.contentType }
    }),
    payloadBuffer(payload.payload)
  ];
}

export function encodeSpotHeader(
  kind: 'spotSend' | 'spotRequest',
  sourceSpotId: string,
  target: ServiceSpotRouteFence | ServiceDirectSpotRouteFence,
  correlation?: bigint,
  operation: ServiceWireOperationId = { high: 0n, low: 1n },
  messageFollowHopCount = 0,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>
): Buffer {
  return encodeServiceRecord(kind, {
    correlation,
    operation,
    messageFollowHopCount,
    sourceSpotId,
    targetSpot: generatedSpotFence(target),
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
}

export interface ServiceActorRelay {
  readonly deadlineUnixMs?: bigint;
  readonly operation: ServiceWireOperationId;
  readonly hopCount: number;
}

export function encodeActorHeader(
  kind: 'actorSend' | 'actorRequest',
  target: ServiceActorRouteFence,
  correlation?: bigint,
  sourceActor?: ServiceActorRef,
  boundSession?: ServiceBoundSessionSource,
  operation: ServiceWireOperationId = { high: 0n, low: 1n },
  messageFollowHopCount = 0,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>,
  deadlineUnixMs?: bigint
): Buffer {
  return encodeServiceRecord(kind, {
    ...(kind === 'actorRequest' && deadlineUnixMs !== undefined ? { deadlineUnixMs } : {}),
    correlation,
    operation,
    messageFollowHopCount,
    sourceActor:
      sourceActor === undefined
        ? undefined
        : { actorId: sourceActor.actorId, generation: sourceActor.generation },
    targetActor: generatedActorFence(target),
    boundSessionTail:
      boundSession === undefined
        ? undefined
        : {
            sourceSessionRid: toGeneratedRoutingId(boundSession.sessionRid),
            sourceBindingGeneration: boundSession.bindingGeneration,
            sourceSessionSequence: boundSession.sequence
          },
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
}

export function encodeLogicalMulticastHeader(
  channelName: string,
  topic: string,
  sourceSpotId: string,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>,
  metadataFrame?: ServiceMetadataWire
): Buffer {
  return encodeServiceRecord(logicalMulticastCommand, {
    channelName,
    topic,
    sourceSpotId,
    metadata: metadataFrame,
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
}

export function encodeActorDestroyHeader(
  correlation: bigint,
  actor: ServiceActorRouteFence
): Buffer {
  return encodeServiceRecord(actorDestroyCommand, {
    correlation,
    actor: generatedActorFence(actor)
  });
}

export function encodeActorJoin(
  correlation: bigint,
  actor: ServiceActorRouteFence,
  entry: boolean,
  target: ServiceSpotRouteFence,
  payload?: ServiceApplicationPayload
): readonly Buffer[] {
  const head = encodeServiceRecord(actorJoinCommand, {
    correlation,
    actor: generatedActorFence(actor),
    entry,
    targetSpot: generatedSpotFence(target),
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
  return payload === undefined ? [head] : [head, payloadBuffer(payload.payload)];
}

export function encodeBoundSessionReplyHeader(
  operation: ServiceWireOperationId,
  source: ServiceBoundSessionSource,
  terminalResult: number,
  failureCode: number,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>
): Buffer {
  return encodeServiceRecord(serviceWireCase(COMMANDS.bound_session_reply), {
    operation,
    sourceBindingGeneration: source.bindingGeneration,
    sourceSessionSequence: source.sequence,
    terminalResult: toWireTerminalResult(terminalResult),
    failureCode: toWireFailureCode(failureCode),
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
}

export function encodeBoundSessionSendHeader(
  actor: ServiceActorRouteFence,
  expectedBindingGeneration: bigint,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>,
  channel?: number
): Buffer {
  return encodeServiceRecord(boundSessionSendCommand, {
    actor: generatedActorFence(actor),
    expectedBindingGeneration,
    channel,
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
}

export function encodeBoundSessionBindHeader(
  correlation: bigint,
  actor: ServiceActorRouteFence,
  sessionRid: string,
  binding: ServiceBoundSessionTransition
): Buffer {
  return encodeServiceRecord(boundSessionBindCommand, {
    correlation,
    actor: generatedActorFence(actor),
    sessionRid: toGeneratedRoutingId(sessionRid),
    binding:
      binding.state === 'active'
        ? { case_1: { bindingGeneration: binding.generation } }
        : { case_2: { retiredBindingGeneration: binding.retiredGeneration } }
  });
}

function generatedRetiredSession(value: ServiceRetiredBoundSessionRouteFence) {
  return {
    ...value,
    sessionOwnerNodeRid: toGeneratedRoutingId(value.sessionOwnerNodeRid),
    sessionRid: toGeneratedRoutingId(value.sessionRid)
  };
}

function fromGeneratedRetiredSession(
  value: ReturnType<typeof generatedRetiredSession>
): ServiceRetiredBoundSessionRouteFence {
  return {
    ...value,
    sessionOwnerNodeRid: fromGeneratedRoutingId(value.sessionOwnerNodeRid),
    sessionRid: fromGeneratedRoutingId(value.sessionRid)
  };
}

export function encodeBoundSessionCloseHeader(
  correlation: bigint,
  actor: ServiceActorRef,
  session: ServiceRetiredBoundSessionRouteFence
): Buffer {
  return encodeServiceRecord(boundSessionCloseCommand, {
    correlation,
    actorId: actor.actorId,
    actorObjectGeneration: actor.generation,
    session: generatedRetiredSession(session)
  });
}

export function encodeBoundSessionUnboundHeader(
  actor: Pick<ServiceActorRef, 'actorId' | 'generation'>,
  session: ServiceRetiredBoundSessionRouteFence
): Buffer {
  return encodeServiceRecord(boundSessionUnboundCommand, {
    actorId: actor.actorId,
    actorObjectGeneration: actor.generation,
    session: generatedRetiredSession(session)
  });
}

export function encodeBoundSessionReplacedHeader(
  actorAuthority: ServiceBoundSessionActorAuthority,
  retiredSession: ServiceRetiredBoundSessionRouteFence
): Buffer {
  return encodeServiceRecord(boundSessionReplacedCommand, {
    actorAuthority: generatedActorFence(actorAuthority),
    retiredSession: generatedRetiredSession(retiredSession)
  });
}

/** Encodes canonical service-wire command 42. */
export function encodeSessionRelocationSeal(value: ServiceSessionRelocationSeal): Buffer {
  return encodeCheckedRelocationHead(sessionRelocationSealCommand, {
    targetNodeRid: toGeneratedRoutingId(value.targetNodeRid),
    targetNodeGeneration: value.targetNodeGeneration,
    relocation: value.relocation,
    coordinator: toGeneratedCoordinatorFence(value.coordinator),
    senderRole: relocationRoleCodes[value.senderRole],
    actor: toGeneratedRouteFence(value.actor),
    ...toGeneratedSessionOwnerFence(value.session)
  });
}

export function projectSessionRelocationSeal(wire: ServiceWireValue): ServiceSessionRelocationSeal {
  if (wire.command !== sessionRelocationSealCommand) fail('Expected a session relocation seal.');
  const value = wire[sessionRelocationSealCommand] as ServiceWireValue;
  return {
    targetNodeRid: fromGeneratedRoutingId(value.targetNodeRid as Uint8Array),
    targetNodeGeneration: value.targetNodeGeneration as bigint,
    relocation: value.relocation as ServiceWireOperationId,
    coordinator: fromGeneratedCoordinatorFence(value.coordinator as GeneratedCoordinatorFence),
    senderRole: relocationRoles[
      value.senderRole as number
    ] as ServiceSessionRelocationSeal['senderRole'],
    actor: fromGeneratedRouteFence(value.actor as GeneratedRouteFence),
    session: fromGeneratedSessionOwnerFence(
      value as ReturnType<typeof toGeneratedSessionOwnerFence>
    )
  };
}

export function encodeSessionRelocationSealed(value: ServiceSessionRelocationSealed): Buffer {
  return encodeCheckedRelocationHead(sessionRelocationSealedCommand, {
    relocation: value.relocation,
    coordinator: toGeneratedCoordinatorFence(value.coordinator),
    actor: toGeneratedRouteFence(value.actor),
    ...toGeneratedSessionOwnerFence(value.session),
    sealResult:
      value.sealResult === 'sealed'
        ? SessionSealResult.SESSION_SEAL_RESULT_SEALED
        : SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT
  });
}

export function projectSessionRelocationSealed(
  wire: ServiceWireValue
): ServiceSessionRelocationSealed {
  if (wire.command !== sessionRelocationSealedCommand)
    fail('Expected a session relocation sealed response.');
  const value = wire[sessionRelocationSealedCommand] as ServiceWireValue;
  return {
    sealResult:
      value.sealResult === SessionSealResult.SESSION_SEAL_RESULT_SEALED
        ? 'sealed'
        : 'bindingAbsent',
    relocation: value.relocation as ServiceWireOperationId,
    coordinator: fromGeneratedCoordinatorFence(value.coordinator as GeneratedCoordinatorFence),
    actor: fromGeneratedRouteFence(value.actor as GeneratedRouteFence),
    session: fromGeneratedSessionOwnerFence(
      value as ReturnType<typeof toGeneratedSessionOwnerFence>
    )
  };
}

export function encodeSessionRelocationRoute(value: ServiceSessionRelocationRoute): Buffer {
  const { route } = value;
  return encodeCheckedRelocationHead(sessionRelocationRouteCommand, {
    relocation: value.relocation,
    coordinator: toGeneratedCoordinatorFence(value.coordinator),
    senderRole: relocationRoleCodes[value.senderRole],
    actorId: value.actor.actorId,
    actorObjectGeneration: value.actor.generation,
    ...toGeneratedSessionOwnerFence(value.session),
    route:
      route.action === 'commit'
        ? { case_1: { ...route, targetNodeRid: toGeneratedRoutingId(route.targetNodeRid) } }
        : { case_2: { currentAuthorityOwnerGeneration: route.currentAuthorityOwnerGeneration } }
  });
}

export function projectSessionRelocationRoute(
  wire: ServiceWireValue
): ServiceSessionRelocationRoute {
  if (wire.command !== sessionRelocationRouteCommand)
    fail('Expected a session relocation route update.');
  const value = wire[sessionRelocationRouteCommand] as ServiceWireValue;
  const route = value.route as ServiceWireValue;
  const common = {
    relocation: value.relocation as ServiceWireOperationId,
    coordinator: fromGeneratedCoordinatorFence(value.coordinator as GeneratedCoordinatorFence),
    actor: {
      actorId: value.actorId as string,
      generation: value.actorObjectGeneration as bigint,
      nodeRid: ''
    },
    session: fromGeneratedSessionOwnerFence(
      value as ReturnType<typeof toGeneratedSessionOwnerFence>
    )
  };
  const role = relocationRoles[value.senderRole as number]!;
  if (route.case_1 === undefined) {
    const abort = route.case_2 as { currentAuthorityOwnerGeneration: bigint };
    return {
      ...common,
      senderRole: role as 'source' | 'coordinator',
      route: { action: 'abort', ...abort }
    };
  }
  const commit = route.case_1 as Omit<
    Extract<ServiceSessionRelocationRoute['route'], { action: 'commit' }>,
    'action' | 'targetNodeRid'
  > & { targetNodeRid: Uint8Array };
  return {
    ...common,
    senderRole: role as 'target' | 'coordinator',
    route: {
      action: 'commit',
      ...commit,
      targetNodeRid: fromGeneratedRoutingId(commit.targetNodeRid)
    }
  };
}

export type ServiceReadyInstanceRecord = Extract<
  ServiceStatefulWireRecord,
  { kind: 'instanceSpot'; activation: 'ready' }
>;

const { InstanceOperationKind } = zlink.framework.service.v1;

function instanceOperation(
  sourceNodeGeneration: bigint,
  sourceNodeRid: string,
  sourceSpotId: string | undefined,
  operationKind: 'send' | 'request',
  operation: ServiceWireOperationId,
  replyRouteId: bigint | undefined,
  metadataFrame: ServiceMetadataWire | undefined,
  payload: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'> | undefined
): ServiceWireValue {
  return {
    sourceNodeGeneration,
    sourceNodeRid: toGeneratedRoutingId(sourceNodeRid),
    sourceSpotId,
    operationKind:
      operationKind === 'send'
        ? InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND
        : InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST,
    operation: operation.high === 0n && operation.low === 0n ? undefined : operation,
    replyRoute: replyRouteId === undefined ? undefined : { replyRouteId },
    metadata: metadataFrame,
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  };
}

export function encodeInstanceSpotHeader(
  route: ServiceInstanceRouteFence,
  sourceNodeGeneration: bigint,
  sourceNodeRid: string,
  sourceSpotId: string | undefined,
  operationKind: 'send' | 'request',
  operation: ServiceWireOperationId,
  replyRouteId?: bigint,
  metadataFrame?: ServiceMetadataWire,
  instanceIntent = false,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>
): Buffer {
  const { targetNodeRid, targetNodeGeneration, targetSpotId, ...authority } = route;
  return encodeServiceRecord(instanceSpotCommand, {
    route: {
      case_1: {
        targetNodeRid: toGeneratedRoutingId(targetNodeRid),
        targetNodeGeneration,
        targetSpotId,
        authority,
        instanceIntent
      }
    },
    ...instanceOperation(
      sourceNodeGeneration,
      sourceNodeRid,
      sourceSpotId,
      operationKind,
      operation,
      replyRouteId,
      metadataFrame,
      payload
    )
  });
}

export function encodeInstanceSpotActivationHeader(
  target: ServiceInstanceColdActivationTarget,
  sourceNodeGeneration: bigint,
  sourceNodeRid: string,
  sourceSpotId: string | undefined,
  operationKind: 'send' | 'request',
  operation: ServiceWireOperationId,
  deadlineUnixMs: bigint,
  replyRouteId?: bigint,
  metadataFrame?: ServiceMetadataWire,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>
): Buffer {
  const { targetNodeRid, descriptorVersion, ...route } = target;
  return encodeServiceRecord(instanceSpotCommand, {
    route: {
      case_2: {
        ...route,
        targetNodeRid: toGeneratedRoutingId(targetNodeRid),
        targetDescriptorVersion: descriptorVersion,
        deadlineUnixMs
      }
    },
    ...instanceOperation(
      sourceNodeGeneration,
      sourceNodeRid,
      sourceSpotId,
      operationKind,
      operation,
      replyRouteId,
      metadataFrame,
      payload
    )
  });
}

export function encodeUserSpotCreateHeader(
  record: Omit<ServiceUserSpotCreateRecord, 'kind'>
): Buffer {
  return encodeServiceRecord(userSpotCreateCommand, { ...toGeneratedUserSpotCreate(record) });
}

export function encodeActorCreateHeader(record: Omit<ServiceActorCreateRecord, 'kind'>): Buffer {
  return encodeServiceRecord(actorCreateCommand, { ...toGeneratedActorCreate(record) });
}

export function encodeUserSpotCloseHeader(
  record: Omit<ServiceUserSpotCloseRecord, 'kind'>
): Buffer {
  return encodeServiceRecord(userSpotCloseCommand, toGeneratedUserSpotClose(record));
}

function generatedMessageFollowRoute(value: ServiceMessageFollowRoute) {
  return value.kind === 'actor'
    ? {
        case_1: {
          actor: generatedActorFence({
            ...value,
            actor: { ...value.actor, nodeRid: value.targetNodeRid }
          })
        }
      }
    : { case_2: { spot: generatedSpotFence(value) } };
}

function fromGeneratedMessageFollowRoute(
  value: ReturnType<typeof generatedMessageFollowRoute>
): ServiceMessageFollowRoute {
  if (value.case_1 !== undefined) {
    const route = fromGeneratedActorFence(value.case_1.actor);
    return {
      kind: 'actor',
      ...route,
      targetNodeRid: route.actor.nodeRid,
      actor: { ...route.actor, nodeRid: '' }
    };
  }
  return { kind: 'spot', ...fromGeneratedSpotFence(value.case_2!.spot) };
}

export function encodeMessageFollowHeader(
  record: Omit<ServiceMessageFollowRecord, 'kind'>
): Buffer {
  return encodeServiceRecord(messageFollowCommand, {
    route: {
      ...record,
      source: generatedMessageFollowRoute(record.source),
      target: generatedMessageFollowRoute(record.target)
    }
  });
}
/** Projects a validated RouteMesh record into the stateful runtime's route model. */
export function decodeStatefulHeader(value: ServiceWireValue): ServiceStatefulWireRecord {
  const kind = value.command as ServiceStatefulWireRecord['kind'];
  const body = (value[kind] ?? {}) as ServiceWireValue;
  const correlation = body.correlation as bigint;
  switch (kind) {
    case 'spotSend':
    case 'spotRequest':
      return {
        kind,
        ...(kind === 'spotRequest' ? { correlation } : {}),
        operation: operationId(body.operation),
        messageFollowHopCount: body.messageFollowHopCount as number,
        sourceSpotId: body.sourceSpotId as string,
        target: fromGeneratedSpotFence(body.targetSpot as ReturnType<typeof generatedSpotFence>)
      };
    case 'actorSend':
    case 'actorRequest': {
      const deadlineUnixMs = body.deadlineUnixMs as bigint | undefined;
      const source = body.sourceActor as Omit<ServiceActorRef, 'nodeRid'> | undefined;
      const bound = body.boundSessionTail as
        | {
            sourceSessionRid: Uint8Array;
            sourceBindingGeneration: bigint;
            sourceSessionSequence: bigint;
          }
        | undefined;
      return {
        kind,
        ...(kind === 'actorRequest' ? { correlation } : {}),
        ...(deadlineUnixMs === undefined ? {} : { deadlineUnixMs }),
        operation: operationId(body.operation),
        messageFollowHopCount: body.messageFollowHopCount as number,
        ...(source === undefined ? {} : { sourceActor: { ...source, nodeRid: '' } }),
        target: fromGeneratedActorFence(body.targetActor as ReturnType<typeof generatedActorFence>),
        ...(bound === undefined
          ? {}
          : {
              boundSession: {
                sessionRid: fromGeneratedRoutingId(bound.sourceSessionRid),
                bindingGeneration: bound.sourceBindingGeneration,
                sequence: bound.sourceSessionSequence
              }
            })
      };
    }
    case 'logicalMulticast':
      return {
        kind,
        channelName: body.channelName as string,
        topic: body.topic as string,
        sourceSpotId: body.sourceSpotId as string
      };
    case 'actorDestroy':
      return {
        kind,
        correlation,
        actor: fromGeneratedActorFence(body.actor as ReturnType<typeof generatedActorFence>)
      };
    case 'actorJoin':
      return {
        kind,
        correlation,
        actor: fromGeneratedActorFence(body.actor as ReturnType<typeof generatedActorFence>),
        entry: body.entry as boolean,
        target: fromGeneratedSpotFence(body.targetSpot as ReturnType<typeof generatedSpotFence>)
      };
    case 'boundSessionReply':
      return {
        kind,
        operation: operationId(body.operation),
        bindingGeneration: body.sourceBindingGeneration as bigint,
        sequence: body.sourceSessionSequence as bigint,
        terminalResult: fromWireTerminalResult(body.terminalResult as number),
        failureCode: fromWireFailureCode(body.failureCode as number | undefined)
      };
    case 'boundSessionSend': {
      const channel = body.channel as number | undefined;
      return {
        kind,
        actor: fromGeneratedActorFence(body.actor as ReturnType<typeof generatedActorFence>),
        expectedBindingGeneration: body.expectedBindingGeneration as bigint,
        ...(channel === undefined ? {} : { channel })
      };
    }
    case 'boundSessionBind': {
      const binding = body.binding as {
        case_1?: { bindingGeneration: bigint };
        case_2?: { retiredBindingGeneration: bigint };
      };
      return {
        kind,
        correlation,
        actor: fromGeneratedActorFence(body.actor as ReturnType<typeof generatedActorFence>),
        sessionRid: fromGeneratedRoutingId(body.sessionRid as Uint8Array),
        binding:
          binding.case_1 === undefined
            ? { state: 'tombstone', retiredGeneration: binding.case_2!.retiredBindingGeneration }
            : { state: 'active', generation: binding.case_1.bindingGeneration }
      };
    }
    case 'boundSessionClose':
      return {
        kind,
        correlation,
        actor: {
          actorId: body.actorId as string,
          generation: body.actorObjectGeneration as bigint
        },
        session: fromGeneratedRetiredSession(
          body.session as ReturnType<typeof generatedRetiredSession>
        )
      };
    case boundSessionUnboundCommand:
      return {
        kind,
        actor: {
          actorId: body.actorId as string,
          generation: body.actorObjectGeneration as bigint
        },
        session: fromGeneratedRetiredSession(
          body.session as ReturnType<typeof generatedRetiredSession>
        )
      };
    case boundSessionReplacedCommand:
      return {
        kind,
        actorAuthority: fromGeneratedActorFence(
          body.actorAuthority as ReturnType<typeof generatedActorFence>
        ),
        retiredSession: fromGeneratedRetiredSession(
          body.retiredSession as ReturnType<typeof generatedRetiredSession>
        )
      };
    case 'instanceSpot':
      return instanceSpotFromWire(body);
    case 'instanceSpotFollow':
      return {
        kind,
        ...instanceSpotSourceFromWire(body),
        messageFollowHopCount: body.messageFollowHopCount as number,
        target: fromGeneratedSpotFence(body.targetSpot as ReturnType<typeof generatedSpotFence>)
      };
    case 'userSpotCreate': {
      const result = fromGeneratedUserSpotCreate(body as unknown as GeneratedUserSpotCreate47);
      return { ...result, operation: operationId(result.operation) };
    }
    case 'actorCreate': {
      const result = fromGeneratedActorCreate(body as unknown as GeneratedActorCreate49);
      return { ...result, operation: operationId(result.operation) };
    }
    case 'userSpotClose': {
      const result = fromGeneratedUserSpotClose(body as unknown as GeneratedUserSpotClose48);
      return { ...result, operation: operationId(result.operation) };
    }
    case 'messageFollow': {
      const route = body.route as Omit<ServiceMessageFollowRecord, 'kind' | 'source' | 'target'> & {
        source: ReturnType<typeof generatedMessageFollowRoute>;
        target: ReturnType<typeof generatedMessageFollowRoute>;
      };
      const source = fromGeneratedMessageFollowRoute(route.source);
      const target = fromGeneratedMessageFollowRoute(route.target);
      const sameObject =
        source.kind === 'actor' && target.kind === 'actor'
          ? source.actor.actorId === target.actor.actorId &&
            source.actor.generation === target.actor.generation
          : source.kind === 'spot' &&
            target.kind === 'spot' &&
            source.spot.spotId === target.spot.spotId &&
            source.spot.generation === target.spot.generation;
      if (!sameObject) fail('Message Follow source and target object identities differ.');
      return {
        kind,
        ...route,
        source,
        target,
        originalOperation: operationId(route.originalOperation)
      };
    }
    default:
      return fail(`Unsupported stateful command '${kind}'.`);
  }
}

function operationId(value: unknown): ServiceWireOperationId {
  const operation = value as Partial<ServiceWireOperationId> | undefined;
  return { high: operation?.high ?? 0n, low: operation?.low ?? 0n };
}

function instanceSpotSourceFromWire(body: ServiceWireValue): ServiceInstanceSpotFollowSource {
  const sourceSpotId = body.sourceSpotId as string | undefined;
  return {
    sourceNodeGeneration: body.sourceNodeGeneration as bigint,
    sourceNodeRid: fromGeneratedRoutingId(body.sourceNodeRid as Uint8Array),
    ...(sourceSpotId === undefined ? {} : { sourceSpotId })
  };
}

function instanceSpotFromWire(
  body: ServiceWireValue
): Extract<ServiceStatefulWireRecord, { kind: 'instanceSpot' }> {
  type InstanceDestination = {
    targetNodeRid: Uint8Array;
    targetNodeGeneration: bigint;
    targetSpotId: string;
  };
  const route = body.route as {
    case_1?: InstanceDestination & {
      authority: Omit<
        ServiceInstanceRouteFence,
        'targetNodeRid' | 'targetNodeGeneration' | 'targetSpotId'
      >;
      instanceIntent: boolean;
    };
    case_2?: InstanceDestination & {
      targetMeshName: string;
      stableType: string;
      targetDescriptorVersion: string;
      deadlineUnixMs: bigint;
    };
  };
  const replyRouteId = (body.replyRoute as { replyRouteId: bigint } | undefined)?.replyRouteId;
  const common = {
    kind: 'instanceSpot' as const,
    ...instanceSpotSourceFromWire(body),
    operation: operationId(body.operation),
    operationKind:
      body.operationKind === InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND
        ? ('send' as const)
        : ('request' as const),
    ...(replyRouteId === undefined ? {} : { replyRouteId })
  };
  const target = route.case_1 ?? route.case_2!;
  const destination = {
    targetNodeRid: fromGeneratedRoutingId(target.targetNodeRid),
    targetNodeGeneration: target.targetNodeGeneration,
    targetSpotId: target.targetSpotId
  };
  return route.case_1 === undefined
    ? {
        ...common,
        activation: 'missing',
        target: {
          ...destination,
          targetMeshName: route.case_2!.targetMeshName,
          stableType: route.case_2!.stableType,
          descriptorVersion: route.case_2!.targetDescriptorVersion
        },
        deadlineUnixMs: route.case_2!.deadlineUnixMs
      }
    : {
        ...common,
        activation: 'ready',
        instanceIntent: route.case_1.instanceIntent,
        route: { ...destination, ...route.case_1.authority }
      };
}

export function encodeStatefulReply(
  correlation: bigint,
  terminalResult: number,
  failureCode: number,
  tail?: ServiceStatefulReplyTail,
  payload?: Pick<ServiceApplicationPayload, 'packetName' | 'contentType'>
): Buffer {
  return encodeServiceRecord(replyCommand, {
    correlation,
    terminalResult: toWireTerminalResult(terminalResult),
    failureCode: toWireFailureCode(failureCode),
    tail: encodeReplyTail(tail),
    payloadDescriptor:
      payload === undefined
        ? undefined
        : { packetName: payload.packetName, contentType: payload.contentType }
  });
}

const { RelocationRole, ReplyRelayAckStatus, SessionSealResult } = zlink.framework.service.v1;
const relocationRoleCodes = {
  source: RelocationRole.RELOCATION_ROLE_SOURCE,
  target: RelocationRole.RELOCATION_ROLE_TARGET,
  coordinator: RelocationRole.RELOCATION_ROLE_COORDINATOR
} as const;
const relocationRoles = Object.fromEntries(
  Object.entries(relocationRoleCodes).map(([role, code]) => [code, role])
) as Record<number, keyof typeof relocationRoleCodes>;
const relayStatuses = {
  terminalReceived: ReplyRelayAckStatus.REPLY_RELAY_ACK_STATUS_TERMINAL_RECEIVED,
  alreadyTerminal: ReplyRelayAckStatus.REPLY_RELAY_ACK_STATUS_ALREADY_TERMINAL
} as const;

export function relocationObjectToWire(value: ServiceWireRelocationObject): ServiceWireValue {
  switch (value.kind) {
    case 'actor':
      return {
        case_1: {
          actorId: value.actorId,
          actorObjectGeneration: value.objectGeneration,
          expectedAuthorityOwnerGeneration: value.expectedAuthorityOwnerGeneration
        }
      };
    case 'userSpot':
      return {
        case_2: {
          spotId: value.spotId,
          spotObjectGeneration: value.objectGeneration,
          expectedAuthorityOwnerGeneration: value.expectedAuthorityOwnerGeneration
        }
      };
    case 'instanceSpot':
      return {
        case_3: {
          instanceType: value.stableType,
          spotId: value.spotId,
          objectGeneration: value.objectGeneration
        }
      };
  }
}

export function relocationObjectFromWire(wire: ServiceWireValue): ServiceWireRelocationObject {
  if (wire.case_1 !== undefined) {
    const value = wire.case_1 as {
      actorId: string;
      actorObjectGeneration: bigint;
      expectedAuthorityOwnerGeneration: bigint;
    };
    return {
      kind: 'actor',
      actorId: value.actorId,
      objectGeneration: value.actorObjectGeneration,
      expectedAuthorityOwnerGeneration: value.expectedAuthorityOwnerGeneration
    };
  }
  if (wire.case_2 !== undefined) {
    const value = wire.case_2 as {
      spotId: string;
      spotObjectGeneration: bigint;
      expectedAuthorityOwnerGeneration: bigint;
    };
    return {
      kind: 'userSpot',
      spotId: value.spotId,
      objectGeneration: value.spotObjectGeneration,
      expectedAuthorityOwnerGeneration: value.expectedAuthorityOwnerGeneration
    };
  }
  const value = wire.case_3 as { instanceType: string; spotId: string; objectGeneration: bigint };
  return {
    kind: 'instanceSpot',
    stableType: value.instanceType,
    spotId: value.spotId,
    objectGeneration: value.objectGeneration
  };
}

export function encodeMaintenanceRelocationFrames(
  value: ServiceMaintenanceRelocationControl
): readonly Uint8Array[] {
  if (value.kind !== 'data') return [encodeMaintenanceRelocationControl(value)];
  return encodeMaintenanceRelocationData(value).frame;
}

export function encodeMaintenanceRelocationData(value: ServiceMaintenanceRelocationData): {
  frame: readonly Uint8Array[];
  recordBytes: Uint8Array;
} {
  const payload = value.frozenRecord.rawPayload;
  const command = relocationDataCommand;
  const body = {
    ...toGeneratedRelocationBase(value),
    object: relocationObjectToWire(value.object),
    senderRole: relocationRoleCodes[value.senderRole],
    record: value.frozenRecord.wire
  };
  validateServiceWireMessage(
    'ServiceRecord',
    { [command]: body },
    { payloadBytes: payload?.byteLength ?? 0 }
  );
  const { bytes: head, fieldBytes: recordBytes } = encodeServiceWireMessageWithFieldBytes(
    'ServiceRecord',
    { [command]: body },
    'FrozenRecord'
  );
  return { frame: payload === undefined ? [head] : [head, payload], recordBytes };
}

export function encodeMaintenanceRelocationControl(
  value: Exclude<ServiceMaintenanceRelocationControl, ServiceMaintenanceRelocationData>
): Buffer {
  const base = {
    ...toGeneratedRelocationBase(value),
    object: relocationObjectToWire(value.object)
  };
  switch (value.kind) {
    case 'prepare':
      return encodeCheckedRelocationHead(relocationPrepareCommand, {
        ...base,
        target: toGeneratedTargetFence(value.target),
        initiatorRole: relocationRoleCodes[value.initiatorRole],
        sourceNodeRid: toGeneratedRoutingId(value.sourceNodeRid),
        sourceNodeGeneration: value.sourceNodeGeneration,
        payloadTotalLength: value.payloadTotalLength,
        payloadChunkCount: value.payloadChunkCount,
        payloadChecksumCrc32c: value.payloadChecksumCrc32c,
        applicationVersion: value.applicationVersion,
        deadlineUnixMs: value.deadlineUnixMs
      });
    case 'ready':
    case 'failed':
      return encodeCheckedRelocationHead(
        value.kind === 'ready' ? relocationReadyCommand : relocationFailedCommand,
        {
          ...base,
          target: toGeneratedTargetFence(value.target),
          senderRole: relocationRoleCodes[value.senderRole],
          failureCode: value.kind === 'failed' ? toWireFailureCode(value.failureCode) : undefined
        }
      );
    case 'cutover':
      return encodeCheckedRelocationHead(relocationCutoverCommand, {
        ...base,
        senderRole: relocationRoleCodes[value.senderRole],
        boundaryRecordCount: value.boundaryRecordCount,
        boundaryChecksumCrc32c: value.boundaryChecksumCrc32c
      });
    case 'state':
      return encodeCheckedRelocationHead(relocationStateCommand, {
        ...base,
        senderRole: relocationRoleCodes[value.senderRole],
        chunkOrdinal: value.chunkOrdinal,
        chunkData: value.chunkData
      });
  }
}

function encodeCheckedRelocationHead(
  command: keyof typeof ServiceWireCommand,
  body: ServiceWireValue,
  payload?: Uint8Array
): Buffer {
  validateServiceWireMessage(
    'ServiceRecord',
    { [command]: body },
    { payloadBytes: payload?.byteLength ?? 0 }
  );
  return encodeServiceRecord(command, body);
}

export function decodeMaintenanceRelocationControl(
  frame: Uint8Array | readonly Uint8Array[]
): ServiceMaintenanceRelocationControl {
  const parts = frame instanceof Uint8Array ? [frame] : frame;
  const { value, payload } = decodeServiceWireFields(parts);
  const result = projectMaintenanceRelocationControl(value, payload);
  if (result === undefined) fail('Unsupported maintenance relocation command.');
  return result;
}

export function projectMaintenanceRelocationControl(
  wire: ServiceWireValue,
  payload?: Uint8Array
): ServiceMaintenanceRelocationControl | undefined {
  const command = wire.command;
  if (
    command !== relocationPrepareCommand &&
    command !== relocationReadyCommand &&
    command !== relocationFailedCommand &&
    command !== relocationCutoverCommand &&
    command !== relocationStateCommand &&
    command !== relocationDataCommand
  )
    return undefined;
  const value = wire[command] as ServiceWireValue;
  const base = {
    relocation: value.relocation as ServiceWireOperationId,
    targetAttemptGeneration: value.targetAttemptGeneration as bigint,
    coordinator: fromGeneratedCoordinatorFence(value.coordinator as GeneratedCoordinatorFence),
    object: relocationObjectFromWire(value.object as ServiceWireValue)
  };
  if (command === relocationPrepareCommand) {
    return {
      kind: 'prepare',
      ...base,
      target: fromGeneratedTargetFence(value.target as GeneratedTargetFence),
      initiatorRole: relocationRoles[value.initiatorRole as number]!,
      sourceNodeRid: fromGeneratedRoutingId(value.sourceNodeRid as Uint8Array),
      sourceNodeGeneration: value.sourceNodeGeneration as bigint,
      payloadTotalLength: value.payloadTotalLength as bigint,
      payloadChunkCount: value.payloadChunkCount as number,
      payloadChecksumCrc32c: value.payloadChecksumCrc32c as number,
      applicationVersion: value.applicationVersion as bigint,
      deadlineUnixMs: value.deadlineUnixMs as bigint
    };
  }
  const senderRole = relocationRoles[value.senderRole as number]!;
  if (command === relocationReadyCommand || command === relocationFailedCommand) {
    const target = fromGeneratedTargetFence(value.target as GeneratedTargetFence);
    return command === relocationReadyCommand
      ? { kind: 'ready', ...base, target, senderRole }
      : {
          kind: 'failed',
          ...base,
          target,
          senderRole,
          failureCode: fromWireFailureCode(value.failureCode as number)
        };
  }
  if (command === relocationDataCommand) {
    const record = value.record as ServiceWireValue;
    return {
      kind: 'data',
      ...base,
      senderRole,
      frozenRecord: projectFrozenRecord(record, payload, receivedServiceWireBytes(record)!)
    };
  }
  if (command === relocationCutoverCommand) {
    return {
      kind: 'cutover',
      ...base,
      senderRole,
      boundaryRecordCount: value.boundaryRecordCount as bigint,
      boundaryChecksumCrc32c: value.boundaryChecksumCrc32c as number
    };
  }
  return {
    kind: 'state',
    ...base,
    senderRole,
    chunkOrdinal: value.chunkOrdinal as number,
    chunkData: value.chunkData as Uint8Array
  };
}

export function encodeMaintenanceReplyRelay(
  value: ServiceMaintenanceReplyRelay
): readonly Uint8Array[] {
  const { payload } = value;
  const head = encodeCheckedRelocationHead(
    replyRelayCommand,
    {
      operation: value.operation,
      replyRouteId: value.replyRouteId,
      context: {
        case_2: {
          ...toGeneratedRelocationBase(value),
          participantId: value.participantId,
          sequence: value.sequence
        }
      },
      terminalResult: toWireTerminalResult(value.terminalResult),
      failureCode: toWireFailureCode(value.failureCode),
      payloadDescriptor:
        payload === undefined
          ? undefined
          : { packetName: payload.packetName, contentType: payload.contentType }
    },
    payload?.bytes
  );
  return payload === undefined ? [head] : [head, payload.bytes];
}

export function decodeMaintenanceReplyRelay(
  frames: readonly Uint8Array[]
): ServiceMaintenanceReplyRelay {
  const { value, payload } = decodeServiceWireFields(frames);
  return projectMaintenanceReplyRelay(value, payload);
}

export function projectMaintenanceReplyRelay(
  wire: ServiceWireValue,
  payload: Uint8Array | undefined
): ServiceMaintenanceReplyRelay {
  if (wire.command !== replyRelayCommand) fail('Expected a maintenance reply relay.');
  const value = wire[replyRelayCommand] as ServiceWireValue;
  const context = (value.context as ServiceWireValue).case_2;
  if (context === undefined) fail('replyRelay context must be maintenanceRelocation.');
  const maintenance = context as ServiceWireValue;
  const descriptor = value.payloadDescriptor as
    { packetName: string; contentType: string } | undefined;
  return {
    relocation: maintenance.relocation as ServiceWireOperationId,
    targetAttemptGeneration: maintenance.targetAttemptGeneration as bigint,
    coordinator: fromGeneratedCoordinatorFence(
      maintenance.coordinator as GeneratedCoordinatorFence
    ),
    operation: value.operation as ServiceWireOperationId,
    replyRouteId: value.replyRouteId as bigint,
    participantId: maintenance.participantId as bigint,
    sequence: maintenance.sequence as bigint,
    terminalResult: fromWireTerminalResult(value.terminalResult as number),
    failureCode: fromWireFailureCode(value.failureCode as number | undefined),
    ...(descriptor === undefined ? {} : { payload: { ...descriptor, bytes: payload! } })
  };
}

export function encodeMaintenanceReplyRelayAck(value: ServiceMaintenanceReplyRelayAck): Buffer {
  return encodeCheckedRelocationHead(replyRelayAckCommand, {
    ...value,
    coordinator: toGeneratedCoordinatorFence(value.coordinator),
    requestSource: toGeneratedRequestSourceFence(value.requestSource),
    status: relayStatuses[value.status]
  });
}

export function projectMaintenanceReplyRelayAck(
  wire: ServiceWireValue
): ServiceMaintenanceReplyRelayAck {
  if (wire.command !== replyRelayAckCommand)
    fail('Expected a maintenance reply relay acknowledgement.');
  const value = wire[replyRelayAckCommand] as ServiceWireValue;
  return {
    relocation: value.relocation as ServiceWireOperationId,
    coordinator: fromGeneratedCoordinatorFence(value.coordinator as GeneratedCoordinatorFence),
    operation: value.operation as ServiceWireOperationId,
    replyRouteId: value.replyRouteId as bigint,
    requestSource: fromGeneratedRequestSourceFence(
      value.requestSource as GeneratedRequestSourceFence
    ),
    status: value.status === relayStatuses.terminalReceived ? 'terminalReceived' : 'alreadyTerminal'
  };
}

const { MeshOperationKind } = zlink.framework.service.v1;
export const operationKindToWire = {
  [OperationKind.NodeRequest]: MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST,
  [OperationKind.ChannelRequest]: MeshOperationKind.MESH_OPERATION_KIND_CHANNEL_REQUEST,
  [OperationKind.SpotRequest]: MeshOperationKind.MESH_OPERATION_KIND_SPOT_REQUEST,
  [OperationKind.ActorRequest]: MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST,
  [OperationKind.ActorLookup]: MeshOperationKind.MESH_OPERATION_KIND_ACTOR_LOOKUP,
  [OperationKind.ActorDestroy]: MeshOperationKind.MESH_OPERATION_KIND_ACTOR_DESTROY,
  [OperationKind.ActorJoin]: MeshOperationKind.MESH_OPERATION_KIND_ACTOR_JOIN,
  [OperationKind.ActorLeave]: MeshOperationKind.MESH_OPERATION_KIND_ACTOR_LEAVE,
  [OperationKind.StreamBind]: MeshOperationKind.MESH_OPERATION_KIND_STREAM_BIND,
  [OperationKind.StreamUnbind]: MeshOperationKind.MESH_OPERATION_KIND_STREAM_UNBIND,
  [OperationKind.StreamClose]: MeshOperationKind.MESH_OPERATION_KIND_STREAM_CLOSE,
  [OperationKind.InstanceSpotRequest]: MeshOperationKind.MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST,
  [OperationKind.UserSpotCreate]: MeshOperationKind.MESH_OPERATION_KIND_USER_SPOT_CREATE,
  [OperationKind.UserSpotClose]: MeshOperationKind.MESH_OPERATION_KIND_USER_SPOT_CLOSE,
  [OperationKind.ActorCreate]: MeshOperationKind.MESH_OPERATION_KIND_ACTOR_CREATE
} as const;
const operationKindFromWire = new Map<number, number>(
  Object.entries(operationKindToWire).map(([internal, wire]) => [wire, Number(internal)])
);
const replyOperationKinds = {
  nodeRequest: OperationKind.NodeRequest,
  channelRequest: OperationKind.ChannelRequest,
  spotRequest: OperationKind.SpotRequest,
  actorRequest: OperationKind.ActorRequest,
  actorDestroy: OperationKind.ActorDestroy,
  actorJoin: OperationKind.ActorJoin,
  streamBind: OperationKind.StreamBind,
  streamUnbind: OperationKind.StreamUnbind,
  boundSessionClose: OperationKind.StreamClose,
  instanceSpotRequest: OperationKind.InstanceSpotRequest,
  userSpotCreate: OperationKind.UserSpotCreate,
  userSpotClose: OperationKind.UserSpotClose,
  actorCreate: OperationKind.ActorCreate
} as const;

export function decodeStatefulReply(
  parts: readonly Uint8Array[],
  expectedCorrelation: bigint,
  operationKind: keyof typeof replyOperationKinds,
  targetNodeRid = ''
): ServiceStatefulReply & { readonly payload?: ServiceApplicationPayload } {
  const { value, payload } = decodeServiceWireFields(parts, {
    contexts: { originalOperationKind: operationKindToWire[replyOperationKinds[operationKind]] }
  });
  if (value.command !== replyCommand) fail('Invalid stateful reply command.');
  const body = value[replyCommand] as ServiceWireValue;
  if (body.correlation !== expectedCorrelation) fail('Stateful reply correlation mismatch.');
  const tail = decodeReplyTail(body.tail as ServiceWireValue, targetNodeRid);
  if (tail?.kind === 'boundSessionReplied' && operationKind !== 'actorRequest') {
    fail('The bound Session reply tail requires an Actor request.');
  }
  return {
    correlation: expectedCorrelation,
    terminalResult: fromWireTerminalResult(body.terminalResult as number),
    failureCode: fromWireFailureCode(body.failureCode as number | undefined),
    ...(tail === undefined ? {} : { tail }),
    ...(payload === undefined ? {} : { payload: serviceApplicationPayload(body, payload) })
  };
}

const { UserSpotCreateResult } = zlink.framework.service.v1;
const userSpotCreateResultToWire = {
  existing: UserSpotCreateResult.USER_SPOT_CREATE_RESULT_EXISTING,
  created: UserSpotCreateResult.USER_SPOT_CREATE_RESULT_CREATED,
  rejected: UserSpotCreateResult.USER_SPOT_CREATE_RESULT_REJECTED
} as const;
type UserSpotCreateResultName = keyof typeof userSpotCreateResultToWire;
const userSpotCreateResultFromWire = new Map<number, UserSpotCreateResultName>(
  (Object.keys(userSpotCreateResultToWire) as UserSpotCreateResultName[]).map((name) => [
    userSpotCreateResultToWire[name],
    name
  ])
);

function decodeReplyTail(
  body: ServiceWireValue,
  targetNodeRid: string
): ServiceStatefulReplyTail | undefined {
  const selectedCase = body.selectedCase as string;
  const tail = body[selectedCase] as ServiceWireValue;
  if (selectedCase === 'otherwiseCase' && tail.boundSessionReplied !== undefined) {
    return { kind: 'boundSessionReplied' };
  }
  switch (selectedCase) {
    case 'case_2': {
      const join = tail.join as {
        case_1?: {
          spotId: string;
          spotObjectGeneration: bigint;
          membershipEpoch: bigint;
          receiveChunkLimitBytes: number;
        };
        case_2?: { spot?: { spotId: string; spotObjectGeneration: bigint } };
      };
      const accepted = join.case_1;
      if (accepted !== undefined) {
        return {
          kind: 'actorJoin',
          joinResult: 0,
          spot: { spotId: accepted.spotId, generation: accepted.spotObjectGeneration },
          membershipEpoch: accepted.membershipEpoch,
          receiveChunkLimitBytes: accepted.receiveChunkLimitBytes
        };
      }
      const spot = join.case_2?.spot;
      return {
        kind: 'actorJoin',
        joinResult: 1,
        ...(spot === undefined
          ? {}
          : { spot: { spotId: spot.spotId, generation: spot.spotObjectGeneration } })
      };
    }
    case 'case_3':
      return {
        kind: 'streamBind',
        bindingGeneration: tail.bindingGeneration as bigint,
        authorityOwnerGeneration: tail.authorityOwnerGeneration as bigint
      };
    case 'case_4':
      return { kind: 'streamBindRejected', rejectionMessage: tail.rejectionMessage as string };
    case 'case_5':
      return {
        kind: 'userSpotCreate',
        createResult: userSpotCreateResultFromWire.get(tail.createResult as number)!,
        spotId: tail.spotId as string,
        objectGeneration: tail.spotObjectGeneration as bigint
      };
    case 'case_6':
      return { kind: 'userSpotClose', closed: tail.closed as boolean };
    case 'case_7': {
      const creation = tail.creation as {
        case_1?: { actorId: string; actorObjectGeneration: bigint };
        case_2?: { actorId: string; actorObjectGeneration: bigint };
        case_3?: { actorId: string; actorObjectGeneration: bigint };
      };
      const actor = creation.case_1 ?? creation.case_2 ?? creation.case_3;
      return {
        kind: 'actorCreate',
        createResult:
          creation.case_1 !== undefined
            ? 'existing'
            : creation.case_2 !== undefined
              ? 'created'
              : 'rejected',
        ...(actor === undefined
          ? {}
          : {
              actor: {
                nodeRid: targetNodeRid,
                actorId: actor.actorId,
                generation: actor.actorObjectGeneration
              }
            })
      };
    }
    default:
      return undefined;
  }
}

export function sessionBindingFromWire(
  actor: ServiceActorRef,
  sessionRid: string,
  sessionOwnerNodeRid: string,
  generation: bigint,
  membershipEpoch: bigint,
  sessionOwnerNodeGeneration?: bigint,
  sessionOwnerId?: string,
  sessionOwnerLeaseGeneration?: bigint
): ServiceSessionBinding {
  return {
    actor,
    sessionRid,
    sessionOwnerNodeRid,
    ...(sessionOwnerNodeGeneration === undefined ? {} : { sessionOwnerNodeGeneration }),
    ...(sessionOwnerId === undefined ? {} : { sessionOwnerId }),
    ...(sessionOwnerLeaseGeneration === undefined ? {} : { sessionOwnerLeaseGeneration }),
    bindingGeneration: generation,
    membershipEpoch
  };
}

function encodeReplyTail(tail: ServiceStatefulReplyTail | undefined): ServiceWireValue {
  switch (tail?.kind) {
    case 'boundSessionReplied':
      return { otherwiseCase: { boundSessionReplied: {} } };
    case 'actorJoin': {
      const spot =
        tail.spot === undefined
          ? undefined
          : {
              spotId: tail.spot.spotId,
              spotObjectGeneration: tail.spot.generation
            };
      return {
        case_2: {
          join:
            tail.joinResult === 0
              ? {
                  case_1: {
                    ...spot,
                    membershipEpoch: tail.membershipEpoch,
                    receiveChunkLimitBytes: tail.receiveChunkLimitBytes ?? 0
                  }
                }
              : { case_2: { spot } }
        }
      };
    }
    case 'streamBind':
      return {
        case_3: {
          bindingGeneration: tail.bindingGeneration,
          authorityOwnerGeneration: tail.authorityOwnerGeneration
        }
      };
    case 'streamBindRejected':
      return { case_4: { rejectionMessage: tail.rejectionMessage } };
    case 'userSpotCreate':
      return {
        case_5: {
          createResult: userSpotCreateResultToWire[tail.createResult],
          spotId: tail.spotId,
          spotObjectGeneration: tail.objectGeneration
        }
      };
    case 'userSpotClose':
      return { case_6: { closed: tail.closed } };
    case 'actorCreate': {
      const actor =
        tail.actor === undefined
          ? undefined
          : {
              actorId: tail.actor.actorId,
              actorObjectGeneration: tail.actor.generation
            };
      return {
        case_7: {
          creation:
            tail.createResult === 'existing'
              ? { case_1: actor }
              : tail.createResult === 'created'
                ? { case_2: actor }
                : { case_3: actor }
        }
      };
    }
    default:
      return { otherwiseCase: {} };
  }
}

function payloadBuffer(payload: Uint8Array): Buffer {
  return Buffer.isBuffer(payload)
    ? payload
    : Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
}

function fail(message: string): never {
  throw new ServiceWireProtocolError(message);
}

export function freezeReadyInstanceSpot(
  source: ServiceWireRequestSourceFence,
  value: ServiceReadyInstanceRecord,
  payload: ServiceApplicationPayload,
  metadataFrame?: ServiceMetadataWire
): ServiceWireFrozenRecord {
  const identity = toGeneratedRequestSourceFence(source);
  const { targetNodeRid, targetNodeGeneration, targetSpotId, ...authority } = value.route;
  const request = value.operationKind === 'request';
  return projectFrozenRecord(
    {
      source:
        value.sourceSpotId === undefined
          ? { case_1: identity }
          : { case_2: { ...identity, sourceSpotId: value.sourceSpotId } },
      metadata: metadataFrame,
      operationId: request ? value.operation : undefined,
      operationKind: request ? operationKindToWire[OperationKind.InstanceSpotRequest] : undefined,
      replyRoute: request ? { case_5: { replyRouteId: value.replyRouteId } } : undefined,
      body: {
        case_14: {
          route: {
            case_1: {
              targetNodeRid: toGeneratedRoutingId(targetNodeRid),
              targetNodeGeneration,
              targetSpotId,
              authority,
              instanceIntent: value.instanceIntent
            }
          },
          sourceNodeGeneration: value.sourceNodeGeneration,
          operationKind: request
            ? InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST
            : InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND,
          payloadDescriptor: { packetName: payload.packetName, contentType: payload.contentType }
        }
      }
    },
    payload.payload
  );
}

/** Freezes a publish that a relocating User Spot accepted and did not run. */
export function freezeSpotPublish(
  source: ServiceWireRequestSourceFence,
  value: Extract<ServiceStatefulWireRecord, { readonly kind: 'logicalMulticast' }>,
  payload: ServiceApplicationPayload,
  metadataFrame?: ServiceMetadataWire
): ServiceWireFrozenRecord {
  const { channelName, topic, sourceSpotId } = value;
  return projectFrozenRecord(
    {
      source: { case_2: { ...toGeneratedRequestSourceFence(source), sourceSpotId } },
      metadata: metadataFrame,
      body: {
        case_7: {
          channelName,
          topic,
          payloadDescriptor: { packetName: payload.packetName, contentType: payload.contentType }
        }
      }
    },
    payload.payload
  );
}

export function projectRelocationSavedWork(
  record: ServiceWireValue,
  payload: Uint8Array,
  recordBytes: Uint8Array | undefined,
  attachment?: ServiceWireSavedWorkAttachment
): ServiceWireFrozenRecord {
  return projectFrozenRecord(record, payload, recordBytes, attachment);
}

function firstWireCase(wire: ServiceWireValue): readonly [name: string, value: ServiceWireValue] {
  const name = Object.keys(wire).find(
    (key) => key.startsWith('case_') || key === 'joinRelocationSavedWork'
  );
  if (name === undefined) fail('Missing frozen record case.');
  return [name, wire[name] as ServiceWireValue];
}

function projectFrozenRecord(
  wire: ServiceWireValue,
  payload: Uint8Array | undefined,
  recordBytes?: Uint8Array,
  attachment?: ServiceWireSavedWorkAttachment
): ServiceWireFrozenRecord {
  const [sourceCase, sourceValue] = firstWireCase(wire.source as ServiceWireValue);
  const source = fromGeneratedRequestSourceFence(
    sourceValue as unknown as GeneratedRequestSourceFence
  );
  const [recordCase, record] = firstWireCase(wire.body as ServiceWireValue);
  const sourceSpotId = sourceValue.sourceSpotId as string | undefined;
  const operation = wire.operationId as ServiceWireOperationId | undefined;
  const replyRoute = wire.replyRoute as ServiceWireValue | undefined;
  const replyRouteId =
    replyRoute === undefined ? undefined : (firstWireCase(replyRoute)[1].replyRouteId as bigint);
  const descriptor = record.payloadDescriptor as
    { packetName: string; contentType: string } | undefined;
  const metadata = wire.metadata as ServiceMetadataWire | undefined;
  const followHop = metadata?.items.find(({ key }) => key === '__zlink.messageFollowHopCount');
  const operationId = operation ?? { high: 0n, low: 0n };
  const instanceSpot =
    recordCase === 'case_14'
      ? instanceSpotFromWire({
          ...record,
          sourceNodeRid: sourceValue.sourceNodeRid,
          sourceSpotId,
          operation: operationId,
          replyRoute: replyRouteId === undefined ? undefined : { replyRouteId }
        })
      : undefined;
  const actor = record.targetActor as ServiceWireValue | undefined;
  const spot = record.targetSpot as ServiceWireValue | undefined;
  let target: ServiceWireFrozenRecord['target'];
  if (actor !== undefined || spot !== undefined) {
    const fence = actor ?? spot!;
    const authority = {
      targetNodeRid: fromGeneratedRoutingId(fence.targetNodeRid as Uint8Array),
      targetNodeGeneration: fence.targetNodeGeneration as bigint,
      authorityOwnerGeneration: fence.expectedAuthorityOwnerGeneration as bigint,
      ownerLeaseGeneration: fence.expectedOwnerLeaseGeneration as bigint
    };
    target =
      actor === undefined
        ? {
            ...authority,
            kind: 'spot',
            spotId: fence.spotId as string,
            generation: fence.spotObjectGeneration as bigint
          }
        : {
            ...authority,
            kind: 'actor',
            actorId: fence.actorId as string,
            generation: fence.actorObjectGeneration as bigint
          };
  }
  return {
    source,
    ...(sourceCase === 'case_4'
      ? {
          boundSession: {
            sessionRid: fromGeneratedRoutingId(sourceValue.sourceSessionRid as Uint8Array),
            bindingGeneration: sourceValue.sourceBindingGeneration as bigint,
            sequence: sourceValue.sourceSessionSequence as bigint
          }
        }
      : {}),
    ...(metadata === undefined ? {} : { metadataFrame: metadata }),
    ...(followHop === undefined ? {} : { messageFollowHopCount: Number(followHop.value) }),
    operationId,
    operationKind:
      wire.operationKind === undefined
        ? 0
        : operationKindFromWire.get(wire.operationKind as number)!,
    ...(replyRouteId === undefined ? {} : { replyRouteId }),
    ...(target === undefined ? {} : { target }),
    ...(descriptor === undefined || payload === undefined
      ? {}
      : {
          applicationPayload: { ...descriptor, bytes: payload }
        }),
    ...(instanceSpot?.activation === 'ready' ? { instanceSpot } : {}),
    ...(recordCase === 'case_7'
      ? { publish: { channelName: record.channelName as string, topic: record.topic as string } }
      : {}),
    ...(sourceSpotId === undefined ? {} : { sourceSpotId }),
    wire,
    ...(recordBytes === undefined ? {} : { recordBytes }),
    ...(payload === undefined ? {} : { rawPayload: payload }),
    ...(attachment === undefined ? {} : { attachment })
  };
}

export function encodeServiceWireFrozenActorApplicationRecord(input: {
  readonly boundSession?: ServiceBoundSessionSource;
  readonly source: ServiceWireRequestSourceFence;
  readonly target: {
    readonly actorId: string;
    readonly objectGeneration: bigint;
    readonly nodeRid: string;
    readonly nodeGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly ownerLeaseGeneration: bigint;
  };
  readonly operationId: ServiceWireOperationId;
  readonly replyRouteId?: bigint;
  readonly payload: NonNullable<ServiceMaintenanceReplyRelay['payload']>;
}): ServiceWireFrozenRecord {
  const request = input.replyRouteId !== undefined;
  const { target, payload } = input;
  return projectFrozenRecord(
    {
      source:
        input.boundSession === undefined
          ? { case_1: toGeneratedRequestSourceFence(input.source) }
          : {
              case_4: {
                ...toGeneratedRequestSourceFence(input.source),
                sourceActorId: target.actorId,
                sourceActorObjectGeneration: target.objectGeneration,
                sourceSessionRid: toGeneratedRoutingId(input.boundSession.sessionRid),
                sourceBindingGeneration: input.boundSession.bindingGeneration,
                sourceSessionSequence: input.boundSession.sequence
              }
            },
      operationId: input.operationId,
      operationKind: request ? operationKindToWire[OperationKind.ActorRequest] : undefined,
      replyRoute: request ? { case_4: { replyRouteId: input.replyRouteId } } : undefined,
      body: {
        [request ? 'case_10' : 'case_9']: {
          targetActor: {
            actorId: target.actorId,
            actorObjectGeneration: target.objectGeneration,
            targetNodeRid: toGeneratedRoutingId(target.nodeRid),
            targetNodeGeneration: target.nodeGeneration,
            expectedAuthorityOwnerGeneration: target.authorityOwnerGeneration,
            expectedOwnerLeaseGeneration: target.ownerLeaseGeneration
          },
          payloadDescriptor: { packetName: payload.packetName, contentType: payload.contentType }
        }
      }
    },
    payload.bytes
  );
}
