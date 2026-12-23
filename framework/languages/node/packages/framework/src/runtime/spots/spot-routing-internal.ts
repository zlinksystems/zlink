import type { RoutingId } from '../../contracts/Common';
import type { ZLinkFrameworkRuntimeState, ZLinkSpotKind } from '../../contracts';
import type { ZLinkPlacementAllocation } from '../locations/internal-location-contracts';

/** What an Instance intent names. Without a type it accepts every Instance Spot. */
export interface ZLinkInstanceIntent {
  readonly instanceSpotType?: string;
}

export interface ZLinkSpotRouteResolver {
  /** Refuses an object that the Instance intent does not name with SpotTypeMismatch. */
  resolve(
    spotId: RoutingId,
    signal: AbortSignal | undefined,
    instanceIntent: ZLinkInstanceIntent
  ): Promise<ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute>;
  resolve(spotId: RoutingId, signal?: AbortSignal): Promise<ZLinkSpotRouteTarget>;
  invalidate?(spotId: RoutingId): void;
  observeAuthorityVersion?(spotId: RoutingId, storeVersion: string): void;
  invalidateIfMatches?(used: ZLinkSpotRouteTarget): void;
}

export interface ZLinkSpotRouteTarget {
  readonly authorityState?: 'ready' | 'closing';
  readonly routerChannelId: string;
  readonly targetNodeRid: RoutingId;
  readonly spotId: RoutingId;
  readonly spotKind: ZLinkSpotKind;
  /** Stable registered type for authority-backed User and Instance Spots. */
  readonly stableType?: string;
  /** Required for user Spot operations and absent for an Entry Spot route. */
  readonly targetSpotGeneration?: bigint;
  /** Authority fence used to install the resolved route in the stateful runtime. */
  readonly targetNodeGeneration?: bigint;
  /** Authority fence used to reject a superseded Spot owner. */
  readonly authorityOwnerGeneration?: bigint;
  /** Internal owner identity paired with ownerLeaseGeneration. */
  readonly targetOwnerId?: string;
  /** Exact owner lease generation paired with the authority route. */
  readonly ownerLeaseGeneration?: bigint;
  /** Store version paired with the authority fence. */
  readonly authorityStoreVersion?: string;
  /** Current state of the owning MeshNode, when the route was resolved from Location Store. */
  readonly targetNodeState?: ZLinkFrameworkRuntimeState;
}

export interface ZLinkInstanceReactivationRoute extends Pick<
  ZLinkSpotRouteTarget,
  'spotId' | 'spotKind' | 'stableType'
> {
  readonly kind: 'coldActivation';
  readonly meshName: string;
  readonly stableType: string;
  /** The room that the ended record still uses until its release. */
  readonly allocation: ZLinkPlacementAllocation;
}
