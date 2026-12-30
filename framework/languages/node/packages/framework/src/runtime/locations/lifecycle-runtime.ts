import {
  type ZLinkActorLocation,
  type ZLinkActorLocationKey,
  ZLinkLocationKind,
  ZLinkLocationWriteIntent,
  type ZLinkLocationWriteResult,
  type ZLinkLocationWriteStatus,
  type ZLinkRouteLocation,
  type ZLinkRouteLocationKey,
  type ZLinkSpotLocation,
  type ZLinkSpotLocationKey
} from './internal-location-contracts';
import { routingIdsEqual } from '../routing-id';
import { sameCapacity } from './placement-capacity';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations/Writes';

export interface ZLinkOwnershipLostEvent {
  readonly kind: ZLinkLocationKind;
  readonly key: string;
}

export type ZLinkDiscardedAuthorityFence = Pick<
  import('./internal-location-contracts').ZLinkAuthoritySnapshot,
  'ownerId' | 'ownerLeaseGeneration' | 'objectGeneration' | 'authorityOwnerGeneration'
> & {
  readonly allocation: Pick<
    import('./internal-location-contracts').ZLinkAuthoritySnapshot['allocation'],
    'descriptor' | 'descriptorLifecycleGeneration'
  >;
};

export function sameAuthorityIncarnation(
  current: import('./internal-location-contracts').ZLinkAuthoritySnapshot,
  fence: ZLinkDiscardedAuthorityFence
): boolean {
  return (
    current.allocation.state === 'active' &&
    current.ownerId === fence.ownerId &&
    current.objectGeneration === fence.objectGeneration &&
    current.authorityOwnerGeneration === fence.authorityOwnerGeneration &&
    current.allocation.descriptor.meshName === fence.allocation.descriptor.meshName &&
    routingIdsEqual(current.allocation.descriptor.rid, fence.allocation.descriptor.rid) &&
    current.allocation.descriptorLifecycleGeneration ===
      fence.allocation.descriptorLifecycleGeneration
  );
}

/** Every authority value the owner token recovery confirms (location runtime §5.1). */
export function sameAuthorityContent(
  current: import('./internal-location-contracts').ZLinkAuthoritySnapshot,
  recorded: import('./internal-location-contracts').ZLinkAuthoritySnapshot
): boolean {
  return (
    sameAuthorityIncarnation(current, recorded) &&
    current.ownerLeaseGeneration === recorded.ownerLeaseGeneration &&
    current.allocation.objectKind === recorded.allocation.objectKind &&
    current.allocation.stableType === recorded.allocation.stableType &&
    sameCapacity(current.allocation.capacity, recorded.allocation.capacity) &&
    Buffer.compare(current.payload, recorded.payload) === 0
  );
}

export interface ZLinkDiscardedAuthorityStore {
  cleanupDiscardedAuthority?(
    key: import('./internal-location-contracts').ZLinkAuthorityKey,
    fence: ZLinkDiscardedAuthorityFence,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<boolean>;
}

/**
 * `unconfirmed` leaves the decision to the next renewal; `relocating` leaves the object to a
 * relocation that has not settled (relocation flow §9).
 */
export type ZLinkRecoveryOutcome = 'recovered' | 'lost' | 'unconfirmed' | 'relocating';

export interface ZLinkExecutionRecovery {
  readonly key: import('./internal-location-contracts').ZLinkAuthorityKey;
  readonly meshName: string;
  readonly memberOf?: { readonly spotId: string; readonly objectGeneration: bigint };
  readonly incarnation: Pick<
    import('./internal-location-contracts').ZLinkAuthoritySnapshot,
    'objectGeneration' | 'authorityOwnerGeneration'
  >;
  cleanup(owner: ZLinkLocationOwnerToken, signal?: AbortSignal): Promise<boolean>;
  run(
    owner: ZLinkLocationOwnerToken,
    canSubmit: () => boolean,
    signal?: AbortSignal
  ): Promise<ZLinkRecoveryOutcome>;
}

export interface IZLinkLocationLifecycleRuntime {
  captureExecutionTerm?(): number | undefined;
  checkExecutionTerm?(createdIn: number): import('../admission').ZLinkExecutionDecision;
  waitForExecutionTerm?(createdIn: number, signal?: AbortSignal): Promise<void>;
  trackExecution?(
    owner: object,
    steadyReady: () => boolean,
    discard: (error: unknown) => void | Promise<void>,
    captureRecovery?: (reference: WeakRef<object>) => ZLinkExecutionRecovery | undefined,
    key?: import('./internal-location-contracts').ZLinkAuthorityKey,
    createdInTerm?: number
  ): void;
  forgetExecution?(owner: object): void;
  discardExecution?(owner: object): void;
  discardSteadyExecution?(owner: object): boolean;
  beginLocalDiscard?(
    authorityKey: import('./internal-location-contracts').ZLinkAuthorityKey | string
  ): () => void;
  awaitLocalDiscard?(
    authorityKey: import('./internal-location-contracts').ZLinkAuthorityKey | string,
    signal?: AbortSignal
  ): Promise<void> | undefined;
  onOwnerLeaseEnded?(listener: () => void): () => void;
  readonly ownerId: string;
  readonly currentOwnerToken?: ZLinkLocationOwnerToken;
  reclaimOwnerAuthorities?(publication?: Promise<void>, signal?: AbortSignal): Promise<void>;
  addOwnershipLostHandler(handler: (event: ZLinkOwnershipLostEvent) => void): void;
  removeOwnershipLostHandler(handler: (event: ZLinkOwnershipLostEvent) => void): void;
  writeActor(
    actor: ZLinkActorLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
  writeSpot(
    spot: ZLinkSpotLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
  writeRoute(
    route: ZLinkRouteLocation,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
  removeActor(
    key: ZLinkActorLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus>;
  removeSpot(
    key: ZLinkSpotLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus>;
  removeRoute(
    key: ZLinkRouteLocationKey,
    generation: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult>;
}
