import { ZLINK_MAX_SPOT_ID_BYTES } from '../../contracts/Common/CoreTypes';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import type { RoutingId, SpotId } from '../../contracts';
import { decodeRoutingId } from '../routing-id';

export const ZLINK_REMOTE_ACTOR_JOIN_PACKET = '__zlink.actor.join_spot.request';
export const REMOTE_ACTOR_JOIN_PACKET = ZLINK_REMOTE_ACTOR_JOIN_PACKET;
export const REMOTE_ACTOR_JOIN_ADMISSION = 'admission';
export const REMOTE_ACTOR_JOIN_ABORT = 'abort';

export interface ZLinkRemoteActorJoinWirePayload {
  readonly packetName?: unknown;
  readonly spotId?: unknown;
  readonly actorId?: unknown;
  readonly actorType?: unknown;
  readonly actorNodeRid?: unknown;
  readonly actorNodeRidHex?: unknown;
  readonly actorGeneration?: unknown;
  readonly actorNodeGeneration?: unknown;
  readonly expectedAuthorityOwnerGeneration?: unknown;
  readonly expectedOwnerLeaseGeneration?: unknown;
  readonly expectedMembershipEpoch?: unknown;
  readonly actorCreateRequest?: unknown;
  readonly phase?: unknown;
  readonly transferId?: unknown;
  readonly sourceSpotId?: unknown;
  readonly routerChannelId?: unknown;
  readonly boundSessionRouterChannelId?: unknown;
  readonly boundSessionTargetNodeRid?: unknown;
  readonly boundSessionSpotId?: unknown;
  readonly request?: unknown;
  readonly requestContentType?: unknown;
  readonly completionOperationHigh?: unknown;
  readonly completionOperationLow?: unknown;
}

export function decodeRemoteActorJoinPayload(payload: unknown): {
  readonly spotId: SpotId;
  readonly actorId: string;
  readonly actorType: string;
  readonly actorNodeRid: RoutingId;
  readonly actorGeneration: string;
  readonly actorNodeGeneration?: string;
  readonly expectedAuthorityOwnerGeneration?: string;
  readonly expectedOwnerLeaseGeneration?: string;
  readonly sourceSpotId?: SpotId;
  readonly routerChannelId?: string;
  readonly boundSessionRouterChannelId?: string;
  readonly boundSessionTargetNodeRid?: RoutingId;
  readonly boundSessionSpotId?: SpotId;
  readonly request: string;
  readonly requestContentType: string;
} {
  if (
    typeof payload !== 'object' ||
    payload === null ||
    (payload as { packetName?: unknown }).packetName !== ZLINK_REMOTE_ACTOR_JOIN_PACKET ||
    typeof (payload as { spotId?: unknown }).spotId !== 'string' ||
    typeof (payload as { actorId?: unknown }).actorId !== 'string' ||
    typeof (payload as { actorType?: unknown }).actorType !== 'string' ||
    typeof (payload as { actorNodeRid?: unknown }).actorNodeRid !== 'string' ||
    typeof (payload as { actorGeneration?: unknown }).actorGeneration !== 'string' ||
    typeof (payload as { request?: unknown }).request !== 'string'
  ) {
    throw new Error('Remote actor join payload is invalid.');
  }
  return {
    spotId: requireSpotId((payload as { spotId: string }).spotId),
    actorId: (payload as { actorId: string }).actorId,
    actorType: (payload as { actorType: string }).actorType,
    actorNodeRid: decodeWireRoutingId(
      (payload as { actorNodeRid: string }).actorNodeRid,
      optionalString(payload, 'actorNodeRidHex')
    ),
    actorGeneration: (payload as { actorGeneration: string }).actorGeneration,
    actorNodeGeneration: optionalString(payload, 'actorNodeGeneration'),
    expectedAuthorityOwnerGeneration: optionalString(payload, 'expectedAuthorityOwnerGeneration'),
    expectedOwnerLeaseGeneration: optionalString(payload, 'expectedOwnerLeaseGeneration'),
    sourceSpotId: optionalSpotId(payload, 'sourceSpotId'),
    routerChannelId: optionalString(payload, 'routerChannelId'),
    boundSessionRouterChannelId: optionalString(payload, 'boundSessionRouterChannelId'),
    boundSessionTargetNodeRid: optionalRoutingId(
      payload,
      'boundSessionTargetNodeRid',
      'boundSessionTargetNodeRidHex'
    ),
    boundSessionSpotId: optionalSpotId(payload, 'boundSessionSpotId'),
    request: (payload as { request: string }).request,
    requestContentType: optionalString(payload, 'requestContentType') ?? ZlinkStreamContentType.Json
  };
}

export function decodeWireRoutingId(text: string, hex: string | undefined): RoutingId {
  return decodeRoutingId(text, hex);
}

function optionalString(value: object, key: string): string | undefined {
  const field = (value as Record<string, unknown>)[key];
  return typeof field === 'string' ? field : undefined;
}

function optionalRoutingId(value: object, textKey: string, hexKey: string): RoutingId | undefined {
  const text = optionalString(value, textKey);
  return text === undefined ? undefined : decodeWireRoutingId(text, optionalString(value, hexKey));
}

function optionalSpotId(value: object, key: string): SpotId | undefined {
  const text = optionalString(value, key);
  return text === undefined ? undefined : requireSpotId(text);
}

function requireSpotId(value: string): SpotId {
  const bytes = Buffer.byteLength(value, 'utf8');
  if (bytes < 1 || bytes > ZLINK_MAX_SPOT_ID_BYTES) {
    throw new Error(`Remote actor SpotId must contain 1..${ZLINK_MAX_SPOT_ID_BYTES} UTF-8 bytes.`);
  }
  return value;
}
