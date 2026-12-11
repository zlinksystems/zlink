import { UINT64_MAX } from '@zlink-systems/stream-wire';
import { createHash } from 'node:crypto';
import type { RoutingId, ZLinkActorJoinOperationId } from '../../contracts';
import {
  decodeZljrRecordV1 as decodeGeneratedZljrRecordV1,
  encodeZljrRecordV1 as encodeGeneratedZljrRecordV1
} from '../protocol/service_wire_pilot_codec.generated';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import { decodeFrozenSavedWork, encodeFrozenSavedWork } from './service-stateful-wire-codec';
import { CONSTANTS } from '../protocol/generated/service_wire_validator.generated';
import {
  encodeServiceWireMessage, parseServiceWireMessage, validateServiceWireMessage, type ServiceWireValue
} from './service-wire-protobuf';
const ACTOR_ID_DIGEST_MAX_BYTES = 0xffff;

export const SHA256_DIGEST_BYTES = 32;

const RECOVERY_CONTENT_TYPE = 'application/x-zlink-actor-routed-join-recovery-v1';
const MAXIMUM_METADATA_BYTES = 256 * 1024;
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
  readonly operationId?: ZLinkActorJoinOperationId;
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
  readonly operationId?: ZLinkActorJoinOperationId;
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

export function encodeCanonicalActorJoinRecoverySavedWork(
  input: CanonicalActorJoinRecoveryRequest
): Buffer {
  const source = { case_1: {
    sourceNodeRid: routingIdBytes(input.sourceNodeRid),
    sourceNodeGeneration: input.actorNodeGeneration,
    sourceOwnerId: input.coordinator.ownerId,
    sourceOwnerLeaseGeneration: input.coordinator.leaseGeneration
  } };
  if (input.operationId === undefined) {
    return encodeFrozenSavedWork({
      source,
      body: { case_1: { payloadDescriptor: {
        packetName: CONSTANTS.joinRecoveryPacketName,
        contentType: RECOVERY_CONTENT_TYPE
      } } }
    }, encodeLegacyActorJoinRecovery(input));
  }
  const body = {
    joinRelocationSavedWork: {
      relocation: recoveryId(input.relocationId),
      handoffId: recoveryId(input.handoffId),
      operation: input.operationId,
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
    reservedPayloadBytes: BigInt(predictedRelocationPayloadBytes(input.request.byteLength, input.relocationContentType)),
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
  validateServiceWireMessage('JoinRelocationSavedWorkPayload', attachment, {});
  const record = { source, body };
  validateServiceWireMessage('FrozenRecord', record, {});
  return encodeFrozenSavedWork(record, encodeServiceWireMessage('JoinRelocationSavedWorkPayload', attachment));
}

function recoveryId(value: string): { readonly high: bigint; readonly low: bigint } {
  const hex = canonicalUuid(value).replaceAll('-', '');
  return { high: BigInt(`0x${hex.slice(0, 16)}`), low: BigInt(`0x${hex.slice(16)}`) };
}

function recoveryIdHex(value: { readonly high: bigint; readonly low: bigint }): string {
  return value.high.toString(16).padStart(16, '0') + value.low.toString(16).padStart(16, '0');
}

export function decodeCanonicalActorJoinRecoverySavedWork(
  encoded: Uint8Array
): CanonicalActorJoinRecovery | undefined {
  const { record, payload } = decodeFrozenSavedWork(encoded);
  const body = record.body as ServiceWireValue;
  const header = body.joinRelocationSavedWork as {
    relocation: { high: bigint; low: bigint };
    handoffId: { high: bigint; low: bigint };
    operation: ZLinkActorJoinOperationId;
  } | undefined;
  if (header === undefined) {
    const descriptor = (body.case_1 as ServiceWireValue | undefined)?.payloadDescriptor as ServiceWireValue | undefined;
    return descriptor?.packetName === CONSTANTS.joinRecoveryPacketName &&
      descriptor.contentType === RECOVERY_CONTENT_TYPE
      ? decodeLegacyActorJoinRecovery(payload)
      : undefined;
  }
  const source = (record.source as ServiceWireValue).case_1 as {
    sourceNodeRid: Uint8Array; sourceNodeGeneration: bigint;
    sourceOwnerId: string; sourceOwnerLeaseGeneration: bigint;
  };
  const bytes = Buffer.from(source.sourceNodeRid.buffer, source.sourceNodeRid.byteOffset, source.sourceNodeRid.byteLength);
  validateServiceWireMessage('FrozenRecord', record, {});
  const attachment = parseServiceWireMessage('JoinRelocationSavedWorkPayload', payload);
  validateServiceWireMessage('JoinRelocationSavedWorkPayload', attachment, {});
  const metadata = attachment.metadata as ServiceWireValue;
  const handoffId = recoveryIdHex(header.handoffId);
  const relocationAggregateId = canonicalUuid(recoveryIdHex(header.relocation));
  if (canonicalUuid(handoffId) !== relocationAggregateId || metadata.reservationToken !== handoffId) {
    throw new TypeError('Canonical Actor Join recovery reservation identity changed.');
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
      request: Buffer.from(attachment.request as Uint8Array),
      reservationToken: metadata.reservationToken,
      reservedPayloadBytes: metadata.reservedPayloadBytes as bigint
    },
    targetSpotId: metadata.targetSpotId as string,
    targetNodeRid: Buffer.from(metadata.targetNodeRid as Uint8Array),
    targetNodeGeneration: metadata.targetNodeGeneration as bigint,
    targetSpotGeneration: metadata.targetSpotGeneration as bigint,
    targetAuthorityOwnerGeneration: metadata.targetAuthorityOwnerGeneration as bigint,
    operationId: header.operation,
    ...(attachment.replyContentType === undefined ? {} : { replyContentType: attachment.replyContentType as string }),
    reply: Buffer.from((attachment.reply as Uint8Array | undefined) ?? [])
  };
}

function encodeLegacyActorJoinRecovery(
  input: CanonicalActorJoinRecoveryRequest
): Buffer {
  const sourceNodeRid = routingIdBytes(input.sourceNodeRid);
  const targetNodeRid = routingIdBytes(input.targetNodeRid);
  const coordinatorNodeRid = routingIdBytes(input.coordinator.nodeRid);
  const operationId = input.operationId;
  const reply = operationId === undefined ? Buffer.alloc(0) : Buffer.from(input.reply ?? []);
  const request = Buffer.from(input.request);
  const replyContentType =
    operationId === undefined
      ? null
      : (nullableText(input.replyContentType ?? null, 'Actor Join reply content type') ?? null);
  const metadata = encodeMetadataJson({
    Request: {
      ActorId: requireText(input.actorId, 'Actor id'),
      ActorType: requireText(input.actorType, 'Actor type'),
      HandoffId: requireText(input.handoffId, 'Actor Join handoff id'),
      BoundSessionNodeRid: null,
      BoundSessionRid: null,
      RelocationContentType: requireText(input.relocationContentType, 'relocation content type'),
      RelocationReference: 'pending',
      RelocationChecksumCrc32c: 0,
      RelocationAggregateId: canonicalUuid(input.relocationId),
      RelocationAggregateGeneration: 1n,
      RelocationInventoryDigest: Buffer.alloc(SHA256_DIGEST_BYTES).toString('base64'),
      RequestContentType: requireText(input.requestContentType, 'Actor Join request content type'),
      Request: '',
      HandoffFrames: [],
      SourceSpotId: requireText(input.sourceSpotId, 'source Spot id'),
      SourceNodeRid: sourceNodeRid.toString('base64'),
      ActorGeneration: nonZeroU64(input.actorGeneration, 'Actor generation'),
      ActorAuthorityOwnerGeneration: nonZeroU64(
        input.actorAuthorityOwnerGeneration,
        'Actor authority owner generation'
      ),
      BoundSessionBindingToken: null,
      BoundSessionBindingGeneration: 0,
      BoundSessionObjectGeneration: 0,
      BoundSessionAuthorityOwnerGeneration: 0,
      BoundSessionMeshName: null,
      BoundSessionTargetNodeGeneration: 0,
      BoundSessionOwnerLeaseGeneration: 0,
      BoundSessionOwnerNodeGeneration: 0,
      BoundSessionAcceptedHighWater: 0,
      BoundSessionSessionOwnerId: null,
      BoundSessionSessionOwnerLeaseGeneration: 0,
      ReservationToken: requireText(input.handoffId, 'Actor Join reservation token'),
      ReservedPayloadBytes: predictedRelocationPayloadBytes(
        request.byteLength,
        input.relocationContentType
      ),
      TargetNodeRid: targetNodeRid.toString('base64'),
      TargetNodeGeneration: nonZeroU64(input.targetNodeGeneration, 'target node generation'),
      TargetSpotGeneration: nonZeroU64(input.targetSpotGeneration, 'target Spot generation'),
      TargetAuthorityOwnerGeneration: nonZeroU64(
        input.targetAuthorityOwnerGeneration,
        'target authority owner generation'
      ),
      TargetSpotAuthorityOwnerGeneration: nonZeroU64(
        input.targetSpotAuthorityOwnerGeneration,
        'target Spot authority owner generation'
      ),
      RelocationCoordinatorOwnerId: requireText(
        input.coordinator.ownerId,
        'relocation coordinator owner id'
      ),
      RelocationCoordinatorLeaseGeneration: nonZeroU64(
        input.coordinator.leaseGeneration,
        'relocation coordinator lease generation'
      ),
      RelocationCoordinatorNodeRid: coordinatorNodeRid.toString('base64'),
      RelocationCoordinatorNodeGeneration: nonZeroU64(
        input.coordinator.nodeGeneration,
        'relocation coordinator node generation'
      ),
      RelocationCoordinatorExpectedAuthorityStoreVersion: requireText(
        input.coordinator.expectedAuthorityStoreVersion,
        'relocation coordinator authority Store version'
      ),
      ActorNodeGeneration: nonZeroU64(input.actorNodeGeneration, 'Actor node generation'),
      ExpectedOwnerLeaseGeneration: nonZeroU64(
        input.expectedOwnerLeaseGeneration,
        'Actor owner lease generation'
      )
    },
    TargetSpotId: requireText(input.targetSpotId, 'target Spot id'),
    TargetNodeRid: targetNodeRid.toString('base64'),
    TargetNodeGeneration: nonZeroU64(input.targetNodeGeneration, 'target node generation'),
    TargetSpotGeneration: nonZeroU64(input.targetSpotGeneration, 'target Spot generation'),
    TargetAuthorityOwnerGeneration: nonZeroU64(
      input.targetAuthorityOwnerGeneration,
      'target authority owner generation'
    ),
    OperationIdHigh: operationId?.high ?? 0n,
    OperationIdLow: operationId?.low ?? 0n,
    ReplyContentType: replyContentType,
    Reply: ''
  });
  if (metadata.byteLength > MAXIMUM_METADATA_BYTES) {
    throw new RangeError('Actor Join recovery metadata exceeds 256 KiB.');
  }
  return Buffer.from(
    encodeGeneratedZljrRecordV1({
      source: {
        nodeRid: Buffer.from(encodeRoutingIdStorageHex(input.sourceNodeRid), 'utf8'),
        nodeGeneration: nonZeroU64(input.actorNodeGeneration, 'source node generation'),
        ownerId: input.coordinator.ownerId,
        ownerLeaseGeneration: nonZeroU64(
          input.coordinator.leaseGeneration,
          'source owner lease generation'
        )
      },
      operation: { high: 0n, low: 0n },
      metadata,
      request,
      reply
    })
  );
}

function decodeLegacyActorJoinRecovery(encoded: Uint8Array): CanonicalActorJoinRecovery {
  const record = decodeGeneratedZljrRecordV1(encoded);
  const metadataBytes = Buffer.from(record.metadata);
  const metadata = JSON.parse(quoteJsonIntegers(metadataBytes.toString('utf8'))) as Record<
    string,
    unknown
  >;
  const requestValue = object(metadata.Request, 'Request');
  const handoffId = text(requestValue.HandoffId, 'Request.HandoffId');
  const relocationAggregateId = canonicalUuid(
    text(requestValue.RelocationAggregateId, 'Request.RelocationAggregateId')
  );
  const reservationToken = text(requestValue.ReservationToken, 'Request.ReservationToken');
  const reservedPayloadBytes = positiveInteger(
    requestValue.ReservedPayloadBytes,
    'Request.ReservedPayloadBytes'
  );
  if (canonicalUuid(handoffId) !== relocationAggregateId || reservationToken !== handoffId) {
    throw new TypeError('Canonical Actor Join recovery reservation identity changed.');
  }
  const request = Buffer.from(record.request);
  const reply = Buffer.from(record.reply);
  const operationHigh = integer(metadata.OperationIdHigh, 'OperationIdHigh');
  const operationLow = integer(metadata.OperationIdLow, 'OperationIdLow');
  const hasOperation = operationHigh !== 0n || operationLow !== 0n;
  const replyContentType = nullableText(metadata.ReplyContentType, 'ReplyContentType');
  if (!hasOperation && replyContentType !== undefined) {
    throw new TypeError('Canonical Actor Join recovery reply identity is invalid.');
  }
  const targetNodeRid = base64(metadata.TargetNodeRid, 'TargetNodeRid');
  const requestTargetNodeRid = base64(requestValue.TargetNodeRid, 'Request.TargetNodeRid');
  if (!targetNodeRid.equals(requestTargetNodeRid)) {
    throw new TypeError('Canonical Actor Join recovery target routing id changed.');
  }
  return {
    source: {
      nodeRid: decodeRoutingId(
        Buffer.from(record.source.nodeRid).toString('utf8'),
        Buffer.from(record.source.nodeRid).toString('hex')
      ) as string,
      nodeGeneration: record.source.nodeGeneration,
      ownerId: record.source.ownerId,
      ownerLeaseGeneration: record.source.ownerLeaseGeneration
    },
    request: {
      actorId: text(requestValue.ActorId, 'Request.ActorId'),
      actorType: text(requestValue.ActorType, 'Request.ActorType'),
      handoffId,
      sourceSpotId: text(requestValue.SourceSpotId, 'Request.SourceSpotId'),
      sourceNodeRid: base64(requestValue.SourceNodeRid, 'Request.SourceNodeRid'),
      actorGeneration: positiveInteger(requestValue.ActorGeneration, 'Request.ActorGeneration'),
      actorAuthorityOwnerGeneration: positiveInteger(
        requestValue.ActorAuthorityOwnerGeneration,
        'Request.ActorAuthorityOwnerGeneration'
      ),
      relocationAggregateId,
      requestContentType: text(requestValue.RequestContentType, 'Request.RequestContentType'),
      request,
      reservationToken,
      reservedPayloadBytes
    },
    targetSpotId: text(metadata.TargetSpotId, 'TargetSpotId'),
    targetNodeRid,
    targetNodeGeneration: positiveInteger(metadata.TargetNodeGeneration, 'TargetNodeGeneration'),
    targetSpotGeneration: positiveInteger(metadata.TargetSpotGeneration, 'TargetSpotGeneration'),
    targetAuthorityOwnerGeneration: positiveInteger(
      metadata.TargetAuthorityOwnerGeneration,
      'TargetAuthorityOwnerGeneration'
    ),
    ...(hasOperation ? { operationId: { high: operationHigh, low: operationLow } } : {}),
    ...(replyContentType === undefined ? {} : { replyContentType }),
    reply
  };
}

export function routingIdBytes(value: RoutingId): Buffer {
  return Buffer.from(encodeRoutingIdStorageHex(value), 'hex');
}

function encodeMetadataJson(value: unknown): Buffer {
  const marker = '__zlink_u64__:';
  const encoded = JSON.stringify(value, (_key, item) =>
    typeof item === 'bigint' ? `${marker}${item.toString()}` : item
  );
  return Buffer.from(encoded.replace(new RegExp(`"${marker}(\\d+)"`, 'gu'), '$1'), 'utf8');
}

function quoteJsonIntegers(value: string): string {
  let result = '';
  let quoted = false;
  let escaped = false;
  for (let index = 0; index < value.length;) {
    const character = value[index]!;
    if (quoted) {
      result += character;
      index += 1;
      if (escaped) escaped = false;
      else if (character === '\\') escaped = true;
      else if (character === '"') quoted = false;
      continue;
    }
    if (character === '"') {
      quoted = true;
      result += character;
      index += 1;
      continue;
    }
    if (character === '-' || (character >= '0' && character <= '9')) {
      let end = index + 1;
      while (end < value.length && value[end]! >= '0' && value[end]! <= '9') end += 1;
      result += `"${value.slice(index, end)}"`;
      index = end;
      continue;
    }
    result += character;
    index += 1;
  }
  return result;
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

function nonZeroU64(value: bigint, name: string): bigint {
  if (value < 1n || value > UINT64_MAX) throw new RangeError(`${name} is invalid.`);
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

function object(value: unknown, name: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${name} must be an object.`);
  }
  return value as Record<string, unknown>;
}

function text(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new TypeError(`${name} is invalid.`);
  return value;
}

function nullableText(value: unknown, name: string): string | undefined {
  return value === null ? undefined : text(value, name);
}

function integer(value: unknown, name: string): bigint {
  if (typeof value !== 'string' || !/^\d+$/u.test(value))
    throw new TypeError(`${name} is invalid.`);
  const parsed = BigInt(value);
  if (parsed > UINT64_MAX) throw new TypeError(`${name} exceeds u64.`);
  return parsed;
}

function positiveInteger(value: unknown, name: string): bigint {
  const parsed = integer(value, name);
  if (parsed === 0n) throw new TypeError(`${name} must not be zero.`);
  return parsed;
}

function base64(value: unknown, name: string): Buffer {
  if (typeof value !== 'string') throw new TypeError(`${name} is invalid.`);
  const decoded = Buffer.from(value, 'base64');
  if (decoded.toString('base64') !== value) throw new TypeError(`${name} is not canonical base64.`);
  return decoded;
}
