import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import { encodeRoutingIdStorageHex } from '../routing-id';
import {
  encodeAuthorityAggregate,
  type AuthorityAggregateMarker
} from './authority-relocation-record';
import type {
  ZLinkAuthoritySnapshot,
  ZLinkCapacityVector,
  ZLinkPendingObjectCreation,
  ZLinkPlacementAllocation
} from './internal-location-contracts';

const LOCATION_RECORD_VERSION = 1;

export type StoredAuthoritySnapshot = Omit<
  ZLinkAuthoritySnapshot,
  'kind' | 'storeVersion' | 'storeNow'
>;

export interface AuthorityRecord {
  readonly snapshot: StoredAuthoritySnapshot;
  readonly terminal?: 'committed' | 'rejected' | 'failed' | 'aborted';
  readonly aggregate?: AuthorityAggregateMarker;
  readonly visibleStoreVersion?: string;
}

export function encodeAuthorityRecord(record: AuthorityRecord): Uint8Array {
  const snapshot = record.snapshot;
  const allocation = snapshot.allocation;
  const { buffer, byteOffset, byteLength } = snapshot.payload;
  const envelope: Record<string, unknown> = {
    recordVersion: LOCATION_RECORD_VERSION,
    payload: Buffer.from(buffer, byteOffset, byteLength).toString('base64'),
    objectGeneration: snapshot.objectGeneration.toString(),
    authorityOwnerGeneration: snapshot.authorityOwnerGeneration.toString(),
    ownerId: snapshot.ownerId,
    ownerLeaseGeneration: snapshot.ownerLeaseGeneration.toString(),
    allocation: {
      state: allocation.state,
      objectKind: canonicalPlacementObjectKind(allocation.objectKind),
      stableType: allocation.stableType,
      descriptor: {
        meshName: allocation.descriptor.meshName,
        routingIdHex: encodeRoutingIdStorageHex(allocation.descriptor.rid)
      },
      descriptorLifecycleGeneration: allocation.descriptorLifecycleGeneration.toString(),
      capacity: canonicalAuthorityCapacity(allocation.capacity)
    },
    pendingCreation: encodePendingCreation(snapshot.pendingCreation)
  };
  // Aggregate progress shares the authority envelope across languages
  // (Location runtime §3.4). Normal authority records omit both progress fields.
  if (record.terminal !== undefined) envelope.terminal = record.terminal;
  const aggregate = encodeAuthorityAggregate(record.aggregate, snapshot.relocation);
  if (aggregate !== undefined) envelope.aggregate = aggregate;
  if (record.visibleStoreVersion !== undefined)
    envelope.visibleStoreVersion = record.visibleStoreVersion;
  const encoded = Buffer.from(JSON.stringify(envelope), 'utf8');
  // The one place that decides the full encoded record size, before any write
  // (spec 01-location-runtime §3.2 "encoded size of the whole authority record", PM 결정 12-11 #19-2).
  if (encoded.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
    throw new RangeError(
      `Authority record must not exceed ${ZLINK_PROVIDER_MAX_VALUE_BYTES} bytes encoded.`
    );
  }
  return encoded;
}

function canonicalPlacementObjectKind(kind: ZLinkPlacementAllocation['objectKind']): string {
  switch (kind) {
    case 'actor':
      return 'actor';
    case 'user_spot':
      return 'userSpot';
    case 'instance_spot':
      return 'instanceSpot';
  }
}

export function canonicalAuthorityCapacity(capacity: ZLinkCapacityVector): Record<string, unknown> {
  return {
    actors: capacity.actors,
    spots: capacity.spots,
    spotType:
      capacity.spotType === undefined
        ? null
        : {
            objectKind: canonicalPlacementObjectKind(capacity.spotType.objectKind),
            stableType: capacity.spotType.stableType,
            count: capacity.spotType.count
          }
  };
}

/** Location runtime §3.4: only an Actor and a User Spot reservation names its stored request. */
function encodePendingCreation(
  pending: ZLinkPendingObjectCreation | undefined
): Record<string, unknown> | null {
  if (pending === undefined) return null;
  const { reservationId, requestContentReference, requestSha256, requestEncodedSize } = pending;
  if (requestSha256 === undefined) return { reservationId };
  return {
    reservationId,
    requestContentReference,
    requestSha256: Buffer.from(requestSha256).toString('hex'),
    requestEncodedSize: Number(requestEncodedSize)
  };
}
