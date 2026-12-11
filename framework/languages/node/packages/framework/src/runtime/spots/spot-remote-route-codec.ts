import type { Message } from '../../contracts/Common/Message';
import type { ActorRef } from '../../contracts';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  type ZLinkChannelEnvelopeCodecRegistry
} from '../channels/channel-envelope';
import {
  attachActorMessageFollowContext,
  ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET,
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
import { decodeRemoteActorPacketRelayPayload } from '../actors/actor-packet-relay-wire';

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

export interface ZLinkRemoteBoundSessionError {
  readonly actorId: string;
  readonly error: unknown;
  readonly packetName: string;
  readonly requestSeq: bigint;
  readonly metadata: ReadonlyMap<string, string>;
  readonly actorPacketTarget?: unknown;
}

export interface ZLinkRemoteActorPacketRelay {
  readonly actorId: string;
  readonly routerChannelId?: string;
  readonly boundSessionTargetNodeRid?: string;
  readonly boundSessionSpotId?: string;
  readonly header: string;
  readonly payload: string;
  readonly actorRef?: ActorRef;
  readonly bindingActorRef?: ActorRef;
  readonly messageFollowContext?: import('../actors').ZLinkActorMessageFollowContext;
  readonly envelope?: ReturnType<typeof decodeChannelEnvelope>;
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
): ReturnType<typeof decodeRemoteBoundSessionResponsePayload> | undefined {
  try {
    const multipart = decodeMultipartPayload(parts, codecs, flowEnabled);
    if (multipart.packetName !== ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET) return undefined;
    return decodeRemoteBoundSessionResponsePayload(multipart.payload);
  } catch {
    return undefined;
  }
}

export function decodeRemoteBoundSessionError(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
): ZLinkRemoteBoundSessionError | undefined {
  try {
    const multipart = decodeMultipartPayload(parts, codecs, flowEnabled);
    if (multipart.packetName !== ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET) return undefined;
    const error = decodeRemoteBoundSessionErrorPayload(multipart.payload);
    return {
      actorId: error.actorId,
      packetName: error.boundPacketName,
      requestSeq: error.requestSeq,
      metadata: metadataOf(error.metadata),
      error: error.error,
      actorPacketTarget: error.actorPacketTarget
    };
  } catch {
    return undefined;
  }
}

export function decodeRemoteActorPacketRelay(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  flowEnabled = true
): ZLinkRemoteActorPacketRelay | undefined {
  try {
    const multipart = decodeMultipartPayload(parts, codecs, flowEnabled);
    if (multipart.packetName !== ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET) return undefined;
    const relay = decodeRemoteActorPacketRelayPayload(multipart.payload);
    return {
      ...relay,
      actorRef: decodeForwardedActorRef(
        {
          actorId: relay.actorId,
          actorNodeRid: relay.actorNodeRid,
          actorNodeRidHex: relay.actorNodeRidHex,
          actorGeneration: relay.actorGeneration
        },
        relay.messageFollowContext
      ),
      bindingActorRef: decodeActorRef({
        actorId: relay.actorId,
        actorNodeRid: relay.bindingActorNodeRid,
        actorNodeRidHex: relay.bindingActorNodeRidHex,
        actorGeneration: relay.bindingActorGeneration
      }),
      messageFollowContext: relay.messageFollowContext,
      envelope: multipart.envelope
    };
  } catch {
    return undefined;
  }
}

function decodeForwardedActorRef(
  payload: {
    readonly actorId?: unknown;
    readonly actorNodeRid?: unknown;
    readonly actorNodeRidHex?: unknown;
    readonly actorGeneration?: unknown;
  },
  messageFollowContext?: import('../actors').ZLinkActorMessageFollowContext
): ActorRef | undefined {
  const actorRef = decodeActorRef(payload);
  return actorRef === undefined || messageFollowContext === undefined
    ? actorRef
    : attachActorMessageFollowContext(actorRef, messageFollowContext);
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
