import { ZLinkEncodedActorReply } from '../messaging/encoded-actor-reply';
import { encodeFrameworkPayload } from '../messaging/payload-codec';
import {
  decodeStreamHeader,
  encodeStreamFrame,
  streamCodecForContentType,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} from '../streams/protocol';

/** Ordinary dispatch and relocation use the same typed Actor reply envelope. */
export function encodeActorReply(
  requestHeaderBytes: Uint8Array,
  kind: ZLinkStreamMessageKind.Response | ZLinkStreamMessageKind.Error,
  payload: unknown,
  serializers: Parameters<typeof encodeFrameworkPayload>[1],
  flowEnabled: boolean
): readonly Buffer[] {
  const requestHeader = decodeStreamHeader(requestHeaderBytes, flowEnabled);
  const encoded =
    payload instanceof ZLinkEncodedActorReply
      ? payload
      : encodeActorReplyPayload(kind, payload, serializers, requestHeader.name);
  const frame = encodeStreamFrame(
    {
      kind,
      codec: encoded.codec,
      flags: ZLinkStreamHeaderFlags.None,
      requestSeq: requestHeader.requestSeq,
      name: '',
      metadata: new Map(),
      correlationId: requestHeader.correlationId,
      flowId: requestHeader.flowId,
      flowOrigin: requestHeader.flowOrigin
    },
    encoded.payload
  );
  return [Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength)];
}

function encodeActorReplyPayload(
  kind: ZLinkStreamMessageKind.Response | ZLinkStreamMessageKind.Error,
  payload: unknown,
  serializers: Parameters<typeof encodeFrameworkPayload>[1],
  packetName: string
): ZLinkEncodedActorReply {
  const { message, contentType } =
    kind === ZLinkStreamMessageKind.Response
      ? encodeFrameworkPayload(payload, serializers, packetName, 'reply')
      : encodeFrameworkPayload(payload);
  try {
    // Binding data() Buffers keep their storage after the message closes.
    return new ZLinkEncodedActorReply(streamCodecForContentType(contentType), message.data());
  } finally {
    message.close();
  }
}
