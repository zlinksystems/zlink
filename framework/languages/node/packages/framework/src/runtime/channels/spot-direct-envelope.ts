import type { ZLinkBackendMessageLike as MessageLike } from '../backend/runtime-values';
import { newChannelCorrelationId, ZLinkChannelMessageKind } from './channel-envelope';

export const SPOT_DIRECT_ENVELOPE = 'zlink.framework.spot-direct.v1';

export function encodeSpotDirectEnvelope(
  kind: ZLinkChannelMessageKind.Request | ZLinkChannelMessageKind.Command,
  channelName: string,
  packetName: string | undefined,
  payload: unknown,
  metadata?: ReadonlyMap<string, string>
): MessageLike {
  return Buffer.from(
    JSON.stringify({
      marker: SPOT_DIRECT_ENVELOPE,
      kind,
      channelName,
      packetName,
      correlationId:
        kind === ZLinkChannelMessageKind.Request ? newChannelCorrelationId() : undefined,
      payload,
      metadata: Object.fromEntries(metadata ?? [])
    })
  );
}
