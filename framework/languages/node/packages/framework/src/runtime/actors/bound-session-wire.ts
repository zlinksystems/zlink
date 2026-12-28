import { FLOW_ORIGIN_VALUES } from '../diagnostics/flow-context';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../contracts/Errors/ZLinkFrameworkException';
import { channelErrorCodeName, channelErrorKindFromCode } from '../channels/channel-envelope';
import { remoteErrorMessage } from '../remote-error';
export const ZLINK_REMOTE_BOUND_SESSION_FENCE_NACK_CODE = 'zlink.bound_session.fence';

/**
 * Permanent command 42/44/45 fence rejection from the session owner. The
 * rejection repeats identically on every retry, so senders must terminate
 * instead of spinning against the fence.
 */
export class ZLinkRemoteBoundSessionFenceError extends Error {
  readonly code = ZLINK_REMOTE_BOUND_SESSION_FENCE_NACK_CODE;

  constructor(message: string) {
    super(message);
    this.name = 'ZLinkRemoteBoundSessionFenceError';
  }
}

export function isRemoteBoundSessionFenceError(error: unknown): boolean {
  if (error instanceof ZLinkRemoteBoundSessionFenceError) return true;
  if (!(error instanceof Error)) return false;
  if ((error as { code?: unknown }).code === ZLINK_REMOTE_BOUND_SESSION_FENCE_NACK_CODE)
    return true;
  // Fallback for transports that only surface the session owner's message.
  return (
    error.message.includes('did not match its command 42 Session seal') ||
    error.message.includes('released Session seal cannot publish a different route') ||
    error.message.includes('was fenced by its binding identity') ||
    error.message.includes('session route seal abort was fenced')
  );
}

/** Encodes a request/reply nack for the command 42/44/45 packet family. */
export function encodeRemoteBoundSessionNack(error: unknown): Record<string, unknown> {
  return {
    ok: false,
    ...(isRemoteBoundSessionFenceError(error)
      ? { code: ZLINK_REMOTE_BOUND_SESSION_FENCE_NACK_CODE }
      : {}),
    message: remoteErrorMessage(error)
  };
}

export const ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET = '__zlink.actor.bound_session.send';
export const ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET = '__zlink.actor.bound_session.response';
export const ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET = '__zlink.actor.bound_session.error';

export function encodeRemoteBoundSessionSendPayload(input: {
  readonly actorId: string;
  readonly actorMeshName?: string;
  readonly actorNodeRid?: string;
  readonly actorNodeRidHex?: string;
  readonly actorGeneration?: string;
  readonly actorOwnershipGeneration?: string;
  readonly relocationSealId?: string;
  readonly frame: Uint8Array;
  readonly flowId?: string;
  readonly flowOrigin?: import('../../contracts').ZLinkFlowOrigin;
  readonly actorPacketTarget?: unknown;
}): Record<string, unknown> {
  return {
    packetName: ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET,
    ...input,
    frame: encodeFrame(input.frame),
    // Spec 27 §3: the wire representation of flow_origin is lowercase
    // (`inbound|timer|application|lifecycle`); the capitalized value is the
    // internal TypeScript union only.
    flowOrigin: encodeWireFlowOrigin(input.flowOrigin)
  };
}

function encodeWireFlowOrigin(
  origin: import('../../contracts').ZLinkFlowOrigin | undefined
): string | undefined {
  return origin === undefined ? undefined : FLOW_ORIGIN_VALUES[origin];
}

export function encodeRemoteBoundSessionResponsePayload(input: {
  readonly actorId: string;
  readonly frame: Uint8Array;
  readonly actorPacketTarget?: unknown;
}): Record<string, unknown> {
  return {
    packetName: ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
    actorId: input.actorId,
    frame: encodeFrame(input.frame),
    actorPacketTarget: input.actorPacketTarget
  };
}

function encodeFrame(frame: Uint8Array): string {
  return Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength).toString('base64');
}

export function encodeRemoteBoundSessionErrorPayload(input: {
  readonly actorId: string;
  readonly boundPacketName: string;
  readonly requestSeq: bigint;
  readonly error: unknown;
  readonly metadata: ReadonlyMap<string, string>;
  readonly actorPacketTarget?: unknown;
}): Record<string, unknown> {
  return {
    packetName: ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
    ...input,
    requestSeq: input.requestSeq.toString(),
    error: {
      code: channelErrorCodeName(
        input.error instanceof ZLinkFrameworkException
          ? input.error.kind
          : ZLinkFrameworkErrorKind.InternalFailure
      ),
      message: remoteErrorMessage(input.error)
    },
    metadata: Object.fromEntries(input.metadata)
  };
}

export function decodeRemoteBoundSessionSendPayload(payload: unknown): {
  readonly actorId: string;
  readonly actorMeshName?: string;
  readonly actorNodeRid?: string;
  readonly actorNodeRidHex?: string;
  readonly actorGeneration?: string;
  readonly actorOwnershipGeneration?: string;
  readonly relocationSealId?: string;
  readonly frame: Buffer;
  readonly flowId?: string;
  readonly flowOrigin?: import('../../contracts').ZLinkFlowOrigin;
  readonly actorPacketTarget?: unknown;
} {
  if (
    typeof payload !== 'object' ||
    payload === null ||
    (payload as { packetName?: unknown }).packetName !== ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET ||
    typeof (payload as { actorId?: unknown }).actorId !== 'string' ||
    typeof (payload as { frame?: unknown }).frame !== 'string'
  ) {
    throw new Error('Remote bound session send payload is invalid.');
  }
  return {
    actorId: (payload as { actorId: string }).actorId,
    actorMeshName: optionalString(payload, 'actorMeshName'),
    actorNodeRid: optionalString(payload, 'actorNodeRid'),
    actorNodeRidHex: optionalString(payload, 'actorNodeRidHex'),
    actorGeneration: optionalString(payload, 'actorGeneration'),
    actorOwnershipGeneration: optionalString(payload, 'actorOwnershipGeneration'),
    relocationSealId: optionalString(payload, 'relocationSealId'),
    frame: Buffer.from((payload as { frame: string }).frame, 'base64'),
    flowId: optionalString(payload, 'flowId'),
    flowOrigin: optionalFlowOrigin(payload),
    actorPacketTarget: (payload as { actorPacketTarget?: unknown }).actorPacketTarget
  };
}

function optionalFlowOrigin(
  payload: object
): import('../../contracts').ZLinkFlowOrigin | undefined {
  // Spec 27 §3 wire spelling (lowercase). This relay JSON is a Node<->Node
  // internal wire deployed atomically with this repository, so the decoder
  // accepts only the spec spelling.
  switch ((payload as { flowOrigin?: unknown }).flowOrigin) {
    case 'inbound':
      return 'Inbound';
    case 'timer':
      return 'Timer';
    case 'application':
      return 'Application';
    case 'lifecycle':
      return 'Lifecycle';
    default:
      return undefined;
  }
}

export function decodeRemoteBoundSessionResponsePayload(payload: unknown): {
  readonly actorId: string;
  readonly frame: Buffer;
  readonly actorPacketTarget?: unknown;
} {
  if (
    typeof payload !== 'object' ||
    payload === null ||
    (payload as { packetName?: unknown }).packetName !==
      ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET ||
    typeof (payload as { actorId?: unknown }).actorId !== 'string' ||
    typeof (payload as { frame?: unknown }).frame !== 'string'
  ) {
    throw new Error('Remote bound session response payload is invalid.');
  }
  return {
    actorId: (payload as { actorId: string }).actorId,
    frame: Buffer.from((payload as { frame: string }).frame, 'base64'),
    actorPacketTarget: (payload as { actorPacketTarget?: unknown }).actorPacketTarget
  };
}

export function decodeRemoteBoundSessionErrorPayload(payload: unknown): {
  readonly actorId: string;
  readonly error: ZLinkFrameworkException;
  readonly boundPacketName: string;
  readonly requestSeq: bigint;
  readonly metadata?: Record<string, string>;
  readonly actorPacketTarget?: unknown;
} {
  if (
    typeof payload !== 'object' ||
    payload === null ||
    (payload as { packetName?: unknown }).packetName !== ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET ||
    typeof (payload as { actorId?: unknown }).actorId !== 'string' ||
    typeof (payload as { boundPacketName?: unknown }).boundPacketName !== 'string' ||
    typeof (payload as { requestSeq?: unknown }).requestSeq !== 'string'
  ) {
    throw new Error('Remote bound session error payload is invalid.');
  }
  const wire = (payload as { error?: { code?: unknown; message?: unknown } }).error;
  const kind = typeof wire?.code === 'string' ? channelErrorKindFromCode(wire.code) : undefined;
  const error =
    kind !== undefined && typeof wire?.message === 'string'
      ? new ZLinkFrameworkException(kind, wire.message)
      : new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.InternalFailure,
          remoteErrorMessage(undefined)
        );
  return {
    actorId: (payload as { actorId: string }).actorId,
    boundPacketName: (payload as { boundPacketName: string }).boundPacketName,
    requestSeq: BigInt((payload as { requestSeq: string }).requestSeq),
    error,
    metadata: metadataRecordOf((payload as { metadata?: unknown }).metadata),
    actorPacketTarget: (payload as { actorPacketTarget?: unknown }).actorPacketTarget
  };
}

export function streamMetadataMap(metadata: unknown): ReadonlyMap<string, string> {
  if (metadata instanceof Map) {
    return new Map(metadata);
  }
  const maybeValues = metadata as { values?: unknown } | undefined;
  if (maybeValues?.values instanceof Map) {
    return new Map(maybeValues.values);
  }
  return new Map();
}

function metadataRecordOf(rawMetadata: unknown): Record<string, string> {
  const metadata: Record<string, string> = {};
  if (typeof rawMetadata === 'object' && rawMetadata !== null) {
    for (const [key, value] of Object.entries(rawMetadata)) {
      if (typeof value === 'string') {
        metadata[key] = value;
      }
    }
  }
  return metadata;
}

function optionalString(value: object, key: string): string | undefined {
  const field = (value as Record<string, unknown>)[key];
  return typeof field === 'string' ? field : undefined;
}
