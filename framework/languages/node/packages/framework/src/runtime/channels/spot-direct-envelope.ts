import { requireWellFormedText } from '../../contracts/Common/WellFormedText';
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
  requireWellFormedText(channelName, 'Channel name');
  if (packetName !== undefined) requireWellFormedText(packetName, 'Message name');
  for (const [key, value] of metadata ?? []) {
    requireWellFormedText(key, 'Application metadata key');
    requireWellFormedText(value, 'Application metadata value');
  }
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
