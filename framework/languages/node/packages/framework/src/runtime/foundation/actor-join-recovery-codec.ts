import { UINT64_MAX } from '@zlink-systems/stream-wire';
import { createHash } from 'node:crypto';
import type { RoutingId, ZLinkActorJoinOperationId } from '../../contracts';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import {
  projectRelocationSavedWork,
  type ServiceWireFrozenRecord
} from './service-stateful-wire-codec';
import { CONSTANTS } from '../protocol/generated/service_wire_validator.generated';
import {
  encodeServiceWireMessageWithFieldBytes,
  type ServiceWireValue
} from './service-wire-protobuf';
import { ServiceWireProtocolError } from './service-wire-m6a-codec';
const ACTOR_ID_DIGEST_MAX_BYTES = 0xffff;

export const SHA256_DIGEST_BYTES = 32;

const FRAMEWORK_METADATA_UPPER_BOUND_BYTES = 64 * 1024;
const ACCEPTED_JOURNAL_UPPER_BOUND_BYTES = 16 * 1024 * 1024;
const SNAPSHOT_APPLICATION_STATE_RESERVATION_BYTES = 64 * 1024 * 1024;
export const RECREATE_RELOCATION_CONTENT_TYPE = CONSTANTS.joinRelocationRecreateContentType;
export const SNAPSHOT_RELOCATION_CONTENT_TYPE = CONSTANTS.joinRelocationSnapshotContentType;

export interface CanonicalActorJoinRecoveryRequest {
  readonly actorId: string;
  readonly actorType: string;
  readonly handoffId: string;
  readonly sourceSpotId: string;
  readonly sourceNodeRid: RoutingId;
  readonly actorGeneration: bigint;
  readonly actorAuthorityOwnerGeneration: bigint;
  readonly actorNodeGeneration: bigint;
  readonly expectedOwnerLeaseGeneration: bigint;
  readonly relocationId: string;
  readonly relocationContentType: string;
  readonly requestContentType: string;
  readonly request: Uint8Array;
  readonly targetSpotId: string;
  readonly targetNodeRid: RoutingId;
  readonly targetNodeGeneration: bigint;
  readonly targetSpotGeneration: bigint;
  readonly targetAuthorityOwnerGeneration: bigint;
  readonly targetSpotAuthorityOwnerGeneration: bigint;
  readonly coordinator: {
    readonly ownerId: string;
    readonly leaseGeneration: bigint;
    readonly nodeRid: RoutingId;
    readonly nodeGeneration: bigint;
    readonly expectedAuthorityStoreVersion: string;
  };
  readonly operationId: ZLinkActorJoinOperationId;
  readonly completionRequested: boolean;
  readonly replyContentType?: string;
  readonly reply?: Uint8Array;
}

export interface CanonicalActorJoinRecovery {
  readonly source: {
    readonly nodeRid: string;
    readonly nodeGeneration: bigint;
    readonly ownerId: string;
    readonly ownerLeaseGeneration: bigint;
  };
  readonly request: {
    readonly actorId: string;
    readonly actorType: string;
    readonly handoffId: string;
    readonly sourceSpotId: string;
    readonly sourceNodeRid: Buffer;
    readonly actorGeneration: bigint;
    readonly actorAuthorityOwnerGeneration: bigint;
    readonly relocationAggregateId: string;
    readonly requestContentType: string;
    readonly request: Buffer;
    readonly reservationToken: string;
    readonly reservedPayloadBytes: bigint;
  };
  readonly targetSpotId: string;
  readonly targetNodeRid: Buffer;
  readonly targetNodeGeneration: bigint;
  readonly targetSpotGeneration: bigint;
  readonly targetAuthorityOwnerGeneration: bigint;
  readonly operationId: ZLinkActorJoinOperationId;
  readonly completionRequested: boolean;
  readonly replyContentType?: string;
  readonly reply: Buffer;
}

export function canonicalActorJoinHandoffId(input: {
  readonly sourceActorNodeRid: Uint8Array;
  readonly actorId: string;
  readonly actorGeneration: bigint;
  readonly sourceActorNodeGeneration: bigint;
  readonly correlation: bigint;
}): string {
  const actor = textBytes(input.actorId, 'actorId');
  if (actor.byteLength > ACTOR_ID_DIGEST_MAX_BYTES)
    throw new RangeError('Actor id exceeds u16 bytes.');
  const digest = createHash('sha256')
    .update(
      Buffer.concat([
        Buffer.from(input.sourceActorNodeRid),
        u16(actor.byteLength),
        actor,
        u64(input.actorGeneration),
        u64(input.sourceActorNodeGeneration),
        u64(input.correlation)
      ])
    )
    .digest()
    .subarray(0, 16);
  return Buffer.from([
    digest[3]!,
    digest[2]!,
    digest[1]!,
    digest[0]!,
    digest[5]!,
    digest[4]!,
    digest[7]!,
    digest[6]!,
    ...digest.subarray(8)
  ]).toString('hex');
}

export function captureCanonicalActorJoinRecoverySavedWork(
  input: CanonicalActorJoinRecoveryRequest
): ServiceWireFrozenRecord {
  const source = {
    case_1: {
      sourceNodeRid: routingIdBytes(input.sourceNodeRid),
      sourceNodeGeneration: input.actorNodeGeneration,
      sourceOwnerId: input.coordinator.ownerId,
      sourceOwnerLeaseGeneration: input.coordinator.leaseGeneration
    }
  };
  const body = {
    joinRelocationSavedWork: {
      relocation: recoveryId(input.relocationId),
      handoffId: recoveryId(input.handoffId),
      operation: input.operationId,
      ...(input.completionRequested ? { completion: {} } : {}),
      payloadDescriptor: {
        packetName: CONSTANTS.joinRecoveryPacketName,
        contentType: CONSTANTS.joinRecoveryContentType
      }
    }
  };
  const metadata = {
    actorId: input.actorId,
    actorType: input.actorType,
    sourceSpotId: input.sourceSpotId,
    actorGeneration: input.actorGeneration,
    actorAuthorityOwnerGeneration: input.actorAuthorityOwnerGeneration,
    expectedOwnerLeaseGeneration: input.expectedOwnerLeaseGeneration,
    relocationContentType: input.relocationContentType,
    requestContentType: input.requestContentType,
    reservationToken: input.handoffId,
    reservedPayloadBytes: BigInt(
      predictedRelocationPayloadBytes(input.request.byteLength, input.relocationContentType)
    ),
    targetSpotId: input.targetSpotId,
    targetNodeRid: routingIdBytes(input.targetNodeRid),
    targetNodeGeneration: input.targetNodeGeneration,
    targetSpotGeneration: input.targetSpotGeneration,
    targetAuthorityOwnerGeneration: input.targetAuthorityOwnerGeneration,
    targetSpotAuthorityOwnerGeneration: input.targetSpotAuthorityOwnerGeneration,
    coordinator: {
      coordinatorOwnerId: input.coordinator.ownerId,
      coordinatorLeaseGeneration: input.coordinator.leaseGeneration,
      coordinatorNodeRid: routingIdBytes(input.coordinator.nodeRid),
      coordinatorNodeGeneration: input.coordinator.nodeGeneration,
      expectedAuthorityStoreVersion: input.coordinator.expectedAuthorityStoreVersion
    },
    actorNodeGeneration: input.actorNodeGeneration
  };
  const attachment = {
    metadata,
    request: input.request,
    replyContentType: input.replyContentType,
    reply: input.reply
  };
  const { bytes, fieldBytes } = encodeServiceWireMessageWithFieldBytes(
    'JoinRelocationSavedWorkPayload',
    attachment,
    'JoinRelocationSavedWorkMetadata'
  );
  return projectRelocationSavedWork({ source, body }, bytes, undefined, {
    message: attachment,
    metadataEncodedBytes: fieldBytes.byteLength
  });
}

function recoveryId(value: string): { readonly high: bigint; readonly low: bigint } {
  const hex = canonicalUuid(value).replaceAll('-', '');
  return { high: BigInt(`0x${hex.slice(0, 16)}`), low: BigInt(`0x${hex.slice(16)}`) };
}

function recoveryIdHex(value: { readonly high: bigint; readonly low: bigint }): string {
  return value.high.toString(16).padStart(16, '0') + value.low.toString(16).padStart(16, '0');
}

export function projectCanonicalActorJoinRecovery(
  frozen: ServiceWireFrozenRecord
): CanonicalActorJoinRecovery | undefined {
  const { wire: record } = frozen;
  const attachment = frozen.attachment?.message;
  const body = record.body as ServiceWireValue;
  const header = body.joinRelocationSavedWork as
    | {
        relocation: { high: bigint; low: bigint };
        handoffId: { high: bigint; low: bigint };
        operation: ZLinkActorJoinOperationId;
        completion?: Record<string, never>;
      }
    | undefined;
  if (header === undefined) return undefined;
  const source = (record.source as ServiceWireValue).case_1 as {
    sourceNodeRid: Uint8Array;
    sourceNodeGeneration: bigint;
    sourceOwnerId: string;
    sourceOwnerLeaseGeneration: bigint;
  };
  const bytes = bufferView(source.sourceNodeRid);
  if (attachment === undefined) {
    throw new ServiceWireProtocolError('Canonical Actor Join recovery attachment is missing.');
  }
  const metadata = attachment.metadata as ServiceWireValue;
  const handoffId = recoveryIdHex(header.handoffId);
  const relocationAggregateId = canonicalUuid(recoveryIdHex(header.relocation));
  if (
    canonicalUuid(handoffId) !== relocationAggregateId ||
    metadata.reservationToken !== handoffId
  ) {
    throw new ServiceWireProtocolError(
      'Canonical Actor Join recovery reservation identity changed.'
    );
  }
  return {
    source: {
      nodeRid: decodeRoutingId(bytes.toString('utf8'), bytes.toString('hex')),
      nodeGeneration: source.sourceNodeGeneration,
      ownerId: source.sourceOwnerId,
      ownerLeaseGeneration: source.sourceOwnerLeaseGeneration
    },
    request: {
      actorId: metadata.actorId as string,
      actorType: metadata.actorType as string,
      handoffId,
      sourceSpotId: metadata.sourceSpotId as string,
      sourceNodeRid: bytes,
      actorGeneration: metadata.actorGeneration as bigint,
      actorAuthorityOwnerGeneration: metadata.actorAuthorityOwnerGeneration as bigint,
      relocationAggregateId,
      requestContentType: metadata.requestContentType as string,
      request: bufferView(attachment.request as Uint8Array),
      reservationToken: metadata.reservationToken,
      reservedPayloadBytes: metadata.reservedPayloadBytes as bigint
    },
    targetSpotId: metadata.targetSpotId as string,
    targetNodeRid: bufferView(metadata.targetNodeRid as Uint8Array),
    targetNodeGeneration: metadata.targetNodeGeneration as bigint,
    targetSpotGeneration: metadata.targetSpotGeneration as bigint,
    targetAuthorityOwnerGeneration: metadata.targetAuthorityOwnerGeneration as bigint,
    operationId: header.operation,
    completionRequested: header.completion !== undefined,
    ...(attachment.replyContentType === undefined
      ? {}
      : { replyContentType: attachment.replyContentType as string }),
    reply:
      attachment.reply === undefined ? Buffer.alloc(0) : bufferView(attachment.reply as Uint8Array)
  };
}

function bufferView(bytes: Uint8Array): Buffer {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

export function routingIdBytes(value: RoutingId): Buffer {
  return Buffer.from(encodeRoutingIdStorageHex(value), 'hex');
}

function canonicalUuid(value: string): string {
  const hex = value.replaceAll('-', '').toLowerCase();
  if (!/^[0-9a-f]{32}$/u.test(hex) || /^0+$/u.test(hex)) {
    throw new TypeError('Actor Join relocation id is invalid.');
  }
  return (
    `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}` +
    `-${hex.slice(16, 20)}-${hex.slice(20)}`
  );
}

function predictedRelocationPayloadBytes(
  requestBytes: number,
  relocationContentType: string
): number {
  if (!Number.isSafeInteger(requestBytes) || requestBytes < 0) {
    throw new RangeError('Actor Join request size is invalid.');
  }
  if (
    relocationContentType !== RECREATE_RELOCATION_CONTENT_TYPE &&
    relocationContentType !== SNAPSHOT_RELOCATION_CONTENT_TYPE
  ) {
    throw new TypeError('Actor Join relocation content type is invalid.');
  }
  return (
    FRAMEWORK_METADATA_UPPER_BOUND_BYTES +
    ACCEPTED_JOURNAL_UPPER_BOUND_BYTES +
    requestBytes +
    (relocationContentType === SNAPSHOT_RELOCATION_CONTENT_TYPE
      ? SNAPSHOT_APPLICATION_STATE_RESERVATION_BYTES
      : 0)
  );
}

function textBytes(value: string, name: string): Buffer {
  const result = Buffer.from(requireText(value, name), 'utf8');
  if (result.includes(0)) throw new TypeError(`${name} contains NUL.`);
  return result;
}

function requireText(value: string | undefined, name: string): string {
  if (value === undefined || value.length === 0) throw new TypeError(`${name} must not be empty.`);
  return value;
}

function u16(value: number): Buffer {
  if (!Number.isInteger(value) || value < 0 || value > 0xffff) throw new RangeError('u16');
  const result = Buffer.alloc(2);
  result.writeUInt16BE(value);
  return result;
}

function u64(value: bigint): Buffer {
  if (value < 0n || value > UINT64_MAX) throw new RangeError('u64');
  const result = Buffer.alloc(8);
  result.writeBigUInt64BE(value);
  return result;
}
