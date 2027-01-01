import { isZLinkMessage, readZLinkMessageDeclaredType } from '../../contracts/Common/ZLinkMessage';
import type { ZLinkBackendMessageLike as MessageLike } from '../backend/runtime-values';
import {
  encodeFrameworkPayloadMessage,
  selectSerializerWithContentType
} from '../messaging/payload-codec';
import {
  encodeChannelEnvelopePartsAtDeadline,
  newChannelCorrelationId,
  ZLinkChannelMessageKind,
  type ZLinkChannelEnvelopeCodecRegistry
} from './channel-envelope';
import { codecsForFrameworkPacket } from './channel-framework-packets';

export const SPOT_DIRECT_ENVELOPE = 'zlink.framework.spot-direct.v1';

/**
 * A JSON value travels inside this one-part JSON envelope. Any other codec's bytes use the
 * channel envelope, whose header carries the content type; the receiver accepts both.
 */
export function encodeSpotDirectEnvelope(
  kind: ZLinkChannelMessageKind.Request | ZLinkChannelMessageKind.Command,
  channelName: string,
  packetName: string | undefined,
  payload: unknown,
  metadata?: ReadonlyMap<string, string>,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  deadlineUnixMs?: number
): readonly MessageLike[] {
  if (!isJsonPayload(payload, codecsForFrameworkPacket(packetName, codecs))) {
    return encodeChannelEnvelopePartsAtDeadline(
      kind,
      channelName,
      packetName,
      payload,
      deadlineUnixMs,
      undefined,
      codecs,
      undefined,
      false,
      metadata
    );
  }
  const head = JSON.stringify({
    marker: SPOT_DIRECT_ENVELOPE,
    deadline: deadlineUnixMs === undefined ? undefined : new Date(deadlineUnixMs).toISOString(),
    kind,
    channelName,
    packetName,
    correlationId: kind === ZLinkChannelMessageKind.Request ? newChannelCorrelationId() : undefined
  });
  const body = encodeFrameworkPayloadMessage(payload, undefined, packetName);
  try {
    return [
      Buffer.from(
        `${head.slice(0, -1)},"payload":${body.getString('utf8')},` +
          `"metadata":${JSON.stringify(Object.fromEntries(metadata ?? []))}}`
      )
    ];
  } finally {
    body.close();
  }
}

function isJsonPayload(
  payload: unknown,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined
): boolean {
  if (!isZLinkMessage(payload)) {
    return selectSerializerWithContentType(payload, codecs) === undefined;
  }
  return (
    !payload.isEncoded() &&
    selectSerializerWithContentType(
      payload.decode(),
      codecs,
      readZLinkMessageDeclaredType(payload)
    ) === undefined
  );
}
