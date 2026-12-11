import type { Message } from '../../contracts/Common/Message';
import type { ActorRef } from '../../contracts';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  type ZLinkChannelEnvelopeCodecRegistry
} from '../channels/channel-envelope';
import {
  ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET
} from '../actors';
import { decodeWireRoutingId } from '../actors/actor-remote-wire';
import {
  decodeRemoteBoundSessionErrorPayload,
  decodeRemoteBoundSessionResponsePayload,
  decodeRemoteBoundSessionSendPayload
} from '../actors/bound-session-wire';

export interface ZLinkRemoteBoundSessionSend {
  readonly actorId: string;
  readonly message: unknown;
  readonly packetName?: string;
  readonly metadata: ReadonlyMap<string, string>;
  readonly actorRef?: ActorRef;
  readonly envelope?: ReturnType<typeof decodeChannelEnvelope>;
  readonly flowId?: string;
  readonly flowOrigin?: import('../../contracts').ZLinkFlowOrigin;
  readonly actorPacketTarget?: unknown;
}

export interface ZLinkRemoteBoundSessionResponse {
  readonly actorId: string;
  readonly message: unknown;
  readonly packetName: string;
  readonly requestSeq: bigint;
  readonly metadata: ReadonlyMap<string, string>;
  readonly compressPayload: boolean;
  readonly actorPacketTarget?: unknown;
}

export interface ZLinkRemoteBoundSessionError {
  readonly actorId: string;
  readonly error: unknown;
  readonly packetName: string;
  readonly requestSeq: bigint;
  readonly metadata: ReadonlyMap<string, string>;
  readonly actorPacketTarget?: unknown;
}

export function decodeRemoteBoundSessionSend(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
): ZLinkRemoteBoundSessionSend | undefined {
  try {
    const decoded = decodeMultipartPayload(parts, codecs, flowEnabled);
    if (decoded.packetName !== ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET) return undefined;
    const send = decodeRemoteBoundSessionSendPayload(decoded.payload);
    return {
      actorId: send.actorId,
      message: send.message,
      packetName: send.boundPacketName,
      metadata: metadataOf(send.metadata),
      actorRef: decodeActorRef({
        actorId: send.actorId,
        actorMeshName: send.actorMeshName,
        actorNodeRid: send.actorNodeRid,
        actorNodeRidHex: send.actorNodeRidHex,
        actorGeneration: send.actorGeneration,
        actorOwnershipGeneration: send.actorOwnershipGeneration
      }),
      envelope: decoded.envelope,
      // Spec 27 §4: with tracing Off the relay body's flow fields are not
      // read into the decoded record (the payload bytes stay untouched).
      flowId: flowEnabled ? send.flowId : undefined,
      flowOrigin: flowEnabled ? send.flowOrigin : undefined,
      actorPacketTarget: send.actorPacketTarget
    };
  } catch {
    return undefined;
  }
}

function decodeActorRef(payload: {
  readonly actorId?: unknown;
  readonly actorMeshName?: unknown;
  readonly actorNodeRid?: unknown;
  readonly actorNodeRidHex?: unknown;
  readonly actorGeneration?: unknown;
  readonly actorOwnershipGeneration?: unknown;
}): ActorRef | undefined {
  if (
    typeof payload.actorId !== 'string' ||
    typeof payload.actorNodeRid !== 'string' ||
    typeof payload.actorGeneration !== 'string' ||
    typeof payload.actorMeshName !== 'string'
  ) {
    return undefined;
  }
  const actorRef = {
    actorId: payload.actorId,
    objectGeneration: BigInt(payload.actorGeneration),
    meshName: payload.actorMeshName,
    nodeRid: decodeWireRoutingId(
      payload.actorNodeRid,
      typeof payload.actorNodeRidHex === 'string' ? payload.actorNodeRidHex : undefined
    )
  } as ActorRef & { ownershipGeneration?: bigint };
  if (typeof payload.actorOwnershipGeneration === 'string') {
    actorRef.ownershipGeneration = BigInt(payload.actorOwnershipGeneration);
  }
  return actorRef;
}

export function decodeRemoteBoundSessionResponse(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
): ZLinkRemoteBoundSessionResponse | undefined {
  const decoded = decodeRemoteBoundSessionControl(
    parts,
    ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
    codecs,
    flowEnabled
  );
  if (decoded === undefined) {
    return undefined;
  }
  return {
    actorId: decoded.actorId,
    message: decoded.payload.message,
    packetName: decoded.packetName,
    requestSeq: decoded.requestSeq,
    metadata: decoded.metadata,
    compressPayload: decoded.payload.compressPayload === true,
    actorPacketTarget: decoded.actorPacketTarget
  };
}

export function decodeRemoteBoundSessionError(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
): ZLinkRemoteBoundSessionError | undefined {
  const decoded = decodeRemoteBoundSessionControl(
    parts,
    ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
    codecs,
    flowEnabled
  );
  if (decoded === undefined) {
    return undefined;
  }
  return {
    actorId: decoded.actorId,
    error: decoded.payload.error,
    packetName: decoded.packetName,
    requestSeq: decoded.requestSeq,
    metadata: decoded.metadata,
    actorPacketTarget: decoded.actorPacketTarget
  };
}

function decodeRemoteBoundSessionControl(
  parts: readonly Message[],
  packetName: string,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
):
  | {
      readonly actorId: string;
      readonly packetName: string;
      readonly requestSeq: bigint;
      readonly metadata: ReadonlyMap<string, string>;
      readonly payload: {
        readonly message?: unknown;
        readonly error?: unknown;
        readonly compressPayload?: unknown;
      };
      readonly actorPacketTarget?: unknown;
    }
  | undefined {
  try {
    const multipart = decodeMultipartPayload(parts, codecs, flowEnabled);
    if (multipart.packetName !== packetName) return undefined;
    const payload = multipart.payload as Record<string, unknown>;
    const decoded =
      packetName === ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET
        ? decodeRemoteBoundSessionResponsePayload(payload)
        : decodeRemoteBoundSessionErrorPayload(payload);
    return {
      actorId: decoded.actorId,
      packetName: decoded.boundPacketName,
      requestSeq: decoded.requestSeq,
      metadata: metadataOf(decoded.metadata),
      payload,
      actorPacketTarget: decoded.actorPacketTarget
    };
  } catch {
    return undefined;
  }
}

function decodeMultipartPayload(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
): {
  readonly packetName?: string;
  readonly payload: unknown;
  readonly envelope?: ReturnType<typeof decodeChannelEnvelope>;
} {
  if (parts.length === 1) {
    const payload = JSON.parse(parts[0].data().toString()) as { readonly packetName?: unknown };
    return {
      packetName: typeof payload.packetName === 'string' ? payload.packetName : undefined,
      payload
    };
  }
  const envelope = decodeChannelEnvelope(parts, undefined, flowEnabled);
  const decodedPayload = decodeChannelPayload(envelope, codecs);
  return {
    packetName: envelope.packetName,
    payload:
      typeof decodedPayload === 'object' && decodedPayload !== null
        ? { ...decodedPayload, packetName: envelope.packetName }
        : decodedPayload,
    envelope
  };
}

function metadataOf(value: unknown): ReadonlyMap<string, string> {
  return new Map(
    Object.entries(
      typeof value === 'object' && value !== null ? (value as Record<string, string>) : {}
    )
  );
}
