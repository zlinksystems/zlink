import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { PROVIDER_STORAGE_NAMESPACE_PREFIX, storeKey } from './in-memory-provider-location-store';
import type { ZLinkCapacityVector, ZLinkMeshNodeDescriptor } from './internal-location-contracts';

export interface CapacityRecord {
  readonly active: CapacityUsage;
  readonly pending: CapacityUsage;
}

export interface CapacityUsage {
  readonly actors: number;
  readonly spots: number;
  readonly spotTypes: Readonly<Record<string, number>>;
}

export function capacityKey(meshName: string, nodeRid: string) {
  return storeKey(
    `${PROVIDER_STORAGE_NAMESPACE_PREFIX}capacity:${encodeURIComponent(meshName)}:${encodeURIComponent(nodeRid)}`
  );
}

const EMPTY_USAGE: CapacityUsage = { actors: 0, spots: 0, spotTypes: {} };
const EMPTY_CAPACITY: CapacityRecord = { active: EMPTY_USAGE, pending: EMPTY_USAGE };

export function emptyCapacityRecord(): CapacityRecord {
  return EMPTY_CAPACITY;
}

export function sameCapacity(left: ZLinkCapacityVector, right: ZLinkCapacityVector): boolean {
  return (
    left.actors === right.actors &&
    left.spots === right.spots &&
    left.spotType?.objectKind === right.spotType?.objectKind &&
    left.spotType?.stableType === right.spotType?.stableType &&
    left.spotType?.count === right.spotType?.count
  );
}

export function capacityAvailable(
  descriptor: ZLinkMeshNodeDescriptor,
  requested: ZLinkCapacityVector,
  capacity: CapacityRecord
): boolean {
  const spotType = requested.spotType;
  const typeCapacity =
    spotType === undefined
      ? undefined
      : descriptor.populationCapacity.spotTypes.find(
          (candidate) =>
            candidate.objectKind === spotType.objectKind &&
            candidate.stableType === spotType.stableType
        );
  const typeKey = spotType === undefined ? undefined : capacityTypeKey(spotType);
  return (
    (descriptor.populationCapacity.actors.limit === 0 ||
      capacity.active.actors + capacity.pending.actors + requested.actors <=
        descriptor.populationCapacity.actors.limit) &&
    (descriptor.populationCapacity.spots.limit === 0 ||
      capacity.active.spots + capacity.pending.spots + requested.spots <=
        descriptor.populationCapacity.spots.limit) &&
    (spotType === undefined ||
      (typeCapacity !== undefined &&
        (typeCapacity.limit === 0 ||
          (capacity.active.spotTypes[typeKey!] ?? 0) +
            (capacity.pending.spotTypes[typeKey!] ?? 0) +
            spotType.count <=
            typeCapacity.limit)))
  );
}

export function addCapacity(usage: CapacityUsage, delta: ZLinkCapacityVector): CapacityUsage {
  return adjustCapacity(usage, delta, 1);
}

export function subtractCapacity(usage: CapacityUsage, delta: ZLinkCapacityVector): CapacityUsage {
  return adjustCapacity(usage, delta, -1);
}

export function adjustCapacity(
  usage: CapacityUsage,
  delta: ZLinkCapacityVector,
  direction: 1 | -1
): CapacityUsage {
  const actors = usage.actors + direction * delta.actors;
  const spots = usage.spots + direction * delta.spots;
  const type = delta.spotType;
  const typeKey = type === undefined ? undefined : capacityTypeKey(type);
  const typeCount =
    type === undefined ? 0 : (usage.spotTypes[typeKey!] ?? 0) + direction * type.count;
  if (actors < 0 || spots < 0 || typeCount < 0) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'Location Store capacity counter underflow.'
    );
  }
  if (typeKey === undefined) return { actors, spots, spotTypes: usage.spotTypes };
  const spotTypes = { ...usage.spotTypes };
  if (typeCount === 0) delete spotTypes[typeKey];
  else spotTypes[typeKey] = typeCount;
  return { actors, spots, spotTypes };
}

function capacityTypeKey(
  value: Pick<NonNullable<ZLinkCapacityVector['spotType']>, 'objectKind' | 'stableType'>
): string {
  return `${value.objectKind}\0${value.stableType}`;
}

export function projectCapacity(
  limits: ZLinkMeshNodeDescriptor['populationCapacity'],
  capacity: CapacityRecord
): ZLinkMeshNodeDescriptor['populationCapacity'] {
  return {
    actors: {
      ...limits.actors,
      active: capacity.active.actors,
      reserved: capacity.pending.actors
    },
    spots: {
      ...limits.spots,
      active: capacity.active.spots,
      reserved: capacity.pending.spots
    },
    spotTypes: limits.spotTypes.map((value) => {
      const key = capacityTypeKey(value);
      return {
        ...value,
        active: capacity.active.spotTypes[key] ?? 0,
        reserved: capacity.pending.spotTypes[key] ?? 0
      };
    })
  };
}
