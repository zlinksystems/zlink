import { ZLinkSpotKind } from '../../contracts';

import { ZLINK_MAX_SPOT_ID_BYTES } from '../../contracts/Common/CoreTypes';
import { decodeRoutingId, routingIdWireHex } from '../routing-id';
import type { ZLinkRemoteActorPacketTarget } from './actor-runtime-state';

export const ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET =
  'zlink.framework.actor.session_disconnected';

export interface ZLinkRemoteActorPacketTargetWire {
  readonly routerChannelId: string;
  readonly targetNodeRid: string;
  readonly targetNodeRidHex?: string;
  readonly spotId: string;
  readonly spotKind: ZLinkSpotKind;
  readonly targetSpotGeneration?: string;
  readonly targetNodeGeneration?: string;
  readonly authorityOwnerGeneration?: string;
  readonly targetOwnerId?: string;
  readonly ownerLeaseGeneration?: string;
  readonly authorityStoreVersion?: string;
}

export function encodeRemoteActorPacketTarget(
  target: ZLinkRemoteActorPacketTarget | undefined
): ZLinkRemoteActorPacketTargetWire | undefined {
  if (target === undefined) {
    return undefined;
  }
  return {
    routerChannelId: target.routerChannelId,
    targetNodeRid: String(target.targetNodeRid),
    targetNodeRidHex: routingIdWireHex(target.targetNodeRid),
    spotId: String(target.spotId),
    spotKind: target.spotKind ?? ZLinkSpotKind.User,
    targetSpotGeneration: target.targetSpotGeneration?.toString(),
    targetNodeGeneration: target.targetNodeGeneration?.toString(),
    authorityOwnerGeneration: target.authorityOwnerGeneration?.toString(),
    targetOwnerId: target.targetOwnerId,
    ownerLeaseGeneration: target.ownerLeaseGeneration?.toString(),
    authorityStoreVersion: target.authorityStoreVersion
  };
}

export function decodeRemoteActorPacketTarget(
  value: unknown
): ZLinkRemoteActorPacketTarget | undefined {
  if (
    typeof value !== 'object' ||
    value === null ||
    typeof (value as { routerChannelId?: unknown }).routerChannelId !== 'string' ||
    typeof (value as { targetNodeRid?: unknown }).targetNodeRid !== 'string' ||
    typeof (value as { spotId?: unknown }).spotId !== 'string'
  ) {
    return undefined;
  }
  return {
    routerChannelId: (value as { routerChannelId: string }).routerChannelId,
    targetNodeRid: decodeRoutingId(
      (value as { targetNodeRid: string }).targetNodeRid,
      (value as { targetNodeRidHex?: unknown }).targetNodeRidHex
    ),
    spotId: requireSpotId((value as { spotId: string }).spotId),
    spotKind:
      (value as { spotKind?: unknown }).spotKind === ZLinkSpotKind.Entry
        ? ZLinkSpotKind.Entry
        : ZLinkSpotKind.User,
    targetSpotGeneration: optionalBigInt(value, 'targetSpotGeneration'),
    targetNodeGeneration: optionalBigInt(value, 'targetNodeGeneration'),
    authorityOwnerGeneration: optionalBigInt(value, 'authorityOwnerGeneration'),
    targetOwnerId: optionalString(value, 'targetOwnerId'),
    ownerLeaseGeneration: optionalBigInt(value, 'ownerLeaseGeneration'),
    authorityStoreVersion: optionalString(value, 'authorityStoreVersion')
  };
}

function requireSpotId(value: string): string {
  const bytes = Buffer.byteLength(value, 'utf8');
  if (bytes < 1 || bytes > ZLINK_MAX_SPOT_ID_BYTES) {
    throw new Error(
      `Actor packet target SpotId must contain 1..${ZLINK_MAX_SPOT_ID_BYTES} UTF-8 bytes.`
    );
  }
  return value;
}

function optionalString(value: object, key: string): string | undefined {
  const field = (value as Record<string, unknown>)[key];
  return typeof field === 'string' ? field : undefined;
}

function optionalBigInt(value: object, key: string): bigint | undefined {
  const field = optionalString(value, key);
  return field === undefined ? undefined : BigInt(field);
}
