import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import { awaitWithAbort } from '../abort';
import type { PendingOperation } from '../foundation/operation-registry';
import { inspectRuntime } from '../internal-observation';
import { listAllMeshNodeDescriptors } from './location-store-pages';
import { isIndeterminateLocationStoreFailure } from './location-store-failure';
import type { ActorRef, RoutingId, SpotId } from '../../contracts/Common';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts/Errors';
import { zlinkDefaultLocationOptions } from '../../contracts/Locations/Options';
import { ZLinkSpotKind } from '../../contracts/Spots';
import { decodeActorAuthorityIdentity } from '../actors/actor-authority-publication';
import { remainingActorRequestTimeout } from '../actors/actor-request-deadline';
import { emitActorOwnerLeaseObservation, isRelocationDebugEnabled } from '../diagnostics';
import { ZLinkStateLane } from '../execution/state-lane';
import {
  decodeServiceClosingSpotAuthority,
  decodeServiceInstanceAuthorityPayload,
  decodeServiceReadySpotAuthority
} from '../foundation/service-authority-payload-codec';
import { serviceRelocationAuthorityApplicationPayload } from '../foundation/service-relocation-runtime';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import {
  type SpotHandle,
  type ZLinkActorSpotHandleResolver,
  type ZLinkSpotHandleResolver,
  createSpotHandle,
  type ResolvedSpotHandle
} from '../spots/spot-handle';

import type {
  ZLinkSpotRouteResolver,
  ZLinkSpotRouteTarget,
  ZLinkInstanceReactivationRoute
} from '../spots/spot-routing-internal';
import { encodeAuthorityKey } from './authority-key-codec';
import { waitForAuthorityChange } from './authority-observation';
import { isKnownZLinkLocationAutoConnectType, isKnownZLinkLocationRole } from './canonical-codec';
import {
  type ZLinkAuthoritySnapshot,
  ZLinkFrameworkRuntimeState,
  ZLinkLocationRole,
  ZLinkLocationTopologyState,
  ZLinkObjectRole,
  type ZLinkActorLocation,
  type ZLinkActorLocationKey,
  type ZLinkLocationReadiness,
  type ZLinkLocationRuntimeQuery,
  type ZLinkPeerLocation,
  type ZLinkPeerLocationFilter,
  type ZLinkPeerLocationResolver,
  type ZLinkRouteLocation,
  type ZLinkRouteLocationKey,
  type ZLinkSpotLocation,
  type ZLinkSpotLocationKey
} from './internal-location-contracts';

import type {
  ZLinkActorLocationStore,
  ZLinkAuthorityStore,
  ZLinkMeshNodeLocationStore,
  ZLinkPeerLocationStore,
  ZLinkRouteLocationStore,
  ZLinkSpotLocationStore
} from './internal-store-contracts';
import { ZLinkLiveRowFilter, ZLinkOwnerLeaseTracker } from './lease-tracker';

export interface ZLinkStoreLocationResolverStores {
  readonly authorityStore: ZLinkAuthorityStore;
  readonly locationStore: ZLinkMeshNodeLocationStore;
  readonly peerStore: ZLinkPeerLocationStore;
  readonly spotStore: ZLinkSpotLocationStore;
  readonly actorStore: ZLinkActorLocationStore;
  readonly routeStore: ZLinkRouteLocationStore;
}

export interface ZLinkLocationResolverEventSink {
  spotResolveMiss(key: ZLinkSpotLocationKey): void;
  actorResolveMiss(key: ZLinkActorLocationKey): void;
  routeResolveMiss(key: ZLinkRouteLocationKey): void;
}

export interface ZLinkStoreLocationResolversOptions {
  readonly diagnosticLease?: ZLinkTelemetryLease;
  readonly stores: ZLinkStoreLocationResolverStores;
  readonly leaseTracker: ZLinkOwnerLeaseTracker;
  readonly events?: ZLinkLocationResolverEventSink;
  readonly spotMeshNames?: readonly string[];
  readonly routeCacheMaxAgeMs?: number;
  readonly admissionOpen?: () => boolean;
  readonly monotonicNowMs?: () => number;
  readonly isStoreReachable?: () => boolean;
  readonly hasStoreTimeReached?: (storeTime: Date) => boolean;
}

interface CachedReadyRoute<TRow> {
  readonly row: TRow;
  readonly expiresAtMs: number;
  readonly storeVersion?: string;
  readonly leaseExpiresAt?: Date;
}

/**
 * Authority payloads are writer-private.  The active outer row is the
 * cross-language route contract when a foreign writer's payload cannot be
 * decoded by this runtime.
 */
function projectCanonicalActorRoute(
  snapshot: ZLinkAuthoritySnapshot,
  actorId: string
): ZLinkResolvedActorRoute | undefined {
  const { allocation } = snapshot;
  const nodeRid = allocation.descriptor.rid;
  if (
    allocation.objectKind !== 'actor' ||
    allocation.state !== 'active' ||
    snapshot.objectGeneration <= 0n ||
    snapshot.ownerLeaseGeneration <= 0n ||
    actorId.length === 0 ||
    allocation.stableType.length === 0 ||
    allocation.descriptor.meshName.length === 0 ||
    String(nodeRid).length === 0 ||
    allocation.descriptorLifecycleGeneration <= 0n
  )
    return undefined;
  return {
    meshName: allocation.descriptor.meshName,
    actorRef: {
      actorId,
      objectGeneration: snapshot.objectGeneration,
      meshName: allocation.descriptor.meshName,
      nodeRid
    },
    actorType: allocation.stableType,
    ownerNodeGeneration: allocation.descriptorLifecycleGeneration,
    ownerId: snapshot.ownerId,
    ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
    authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
    authorityStoreVersion: snapshot.storeVersion.value
  };
}

export interface ZLinkResolvedActorRoute {
  readonly meshName: string;
  readonly actorRef: ActorRef;
  readonly actorType: string;
  readonly ownerNodeGeneration: bigint;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly authorityStoreVersion: string;
  readonly spotId?: string;
  readonly spotGeneration?: bigint;
}

export type ZLinkDirectActorRouteResolution =
  | { readonly kind: 'ready'; readonly route: ZLinkResolvedActorRoute }
  | { readonly kind: 'missing' }
  | {
      readonly kind: 'owner_unavailable';
      readonly authorityGeneration: bigint;
      readonly remainingLeaseMs: number;
    };

export interface ZLinkActorRouteInvalidationFence {
  readonly actorId: string;
  readonly objectGeneration: bigint;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerLeaseGeneration: bigint;
}

export interface ZLinkSpotRouteInvalidationFence {
  readonly spotId: string;
  readonly objectGeneration: bigint;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerLeaseGeneration: bigint;
}

export class ZLinkStoreLocationResolvers
  implements ZLinkPeerLocationResolver, ZLinkSpotHandleResolver, ZLinkActorSpotHandleResolver
{
  [inspectRuntime]() {
    return Object.freeze({
      spotRouteKeys: Object.freeze([...this.spotRoutes.keys()]),
      actorRouteKeys: Object.freeze([...this.actorRoutes.keys()]),
      directActorRouteKeys: Object.freeze([...this.directActorRoutes.keys()])
    });
  }

  private readonly lane = new ZLinkStateLane();
  private readonly liveRows: ZLinkLiveRowFilter;
  private readonly monotonicNowMs: () => number;
  private readonly actorRoutes = new Map<string, CachedReadyRoute<ZLinkActorLocation>>();
  private readonly directActorRoutes = new Map<string, CachedReadyRoute<ZLinkResolvedActorRoute>>();
  private cacheEpoch = 0;
  private readonly spotRoutes = new Map<string, CachedReadyRoute<ZLinkSpotLocation>>();
  private nextActorPlacement = 0n;

  constructor(private readonly options: ZLinkStoreLocationResolversOptions) {
    this.liveRows = new ZLinkLiveRowFilter();
    this.monotonicNowMs = options.monotonicNowMs ?? (() => performance.now());
  }

  async listLivePeers(
    filter: ZLinkPeerLocationFilter,
    signal?: AbortSignal
  ): Promise<readonly ZLinkPeerLocation[]> {
    const rows = await this.options.stores.peerStore.listPeers(filter, signal);
    return await this.liveRows.filter(
      rows,
      (row, signal) => this.options.leaseTracker.isOwnerLive(row.ownerId, signal),
      signal,
      (row) =>
        isKnownZLinkLocationAutoConnectType(row.autoConnectType) &&
        isKnownZLinkLocationRole(row.role)
    );
  }

  async resolveEntrySpotNode(
    spotId: SpotId,
    meshNames: readonly string[],
    signal?: AbortSignal
  ): Promise<
    | {
        readonly meshName: string;
        readonly nodeRid: RoutingId;
        readonly spotId: SpotId;
        readonly targetNodeGeneration: bigint;
        readonly targetOwnerId: string;
        readonly ownerLeaseGeneration: bigint;
      }
    | undefined
  > {
    for (const meshName of meshNames) {
      const descriptors = await this.liveRows.filter(
        await listAllMeshNodeDescriptors(this.options.stores.locationStore, meshName, signal),
        (descriptor, signal) => this.options.leaseTracker.isOwnerTokenLive(descriptor, signal),
        signal
      );
      const descriptor = descriptors.find(
        (candidate) =>
          candidate.entrySpotId === spotId &&
          candidate.objectRole === ZLinkObjectRole.Server &&
          // An Entry Spot accepts new joins only while its owning node is Serving.
          // Preparing/retiring/error rows may still be visible during replacement,
          // but routing them would turn a valid transfer into NotConnected.
          candidate.state === ZLinkFrameworkRuntimeState.Serving
      );
      if (descriptor !== undefined) {
        return {
          meshName,
          nodeRid: descriptor.rid,
          spotId,
          targetNodeGeneration: descriptor.lifecycleGeneration,
          targetOwnerId: descriptor.ownerId,
          ownerLeaseGeneration: descriptor.leaseGeneration
        };
      }
    }
    return undefined;
  }

  async selectActorPlacement(
    meshName: string,
    actorType: string,
    excludedNodeRid: RoutingId,
    signal?: AbortSignal,
    excludedCandidateRids: ReadonlySet<string> = new Set()
  ): Promise<RoutingId | undefined> {
    const descriptors = await listAllMeshNodeDescriptors(
      this.options.stores.locationStore,
      meshName,
      signal
    );
    const liveDescriptors = await this.liveRows.filter(
      descriptors,
      (descriptor, signal) => this.options.leaseTracker.isOwnerTokenLive(descriptor, signal),
      signal
    );
    const candidates = liveDescriptors.filter((descriptor) => {
      const capacity = descriptor.populationCapacity.actors;
      return (
        descriptor.state === ZLinkFrameworkRuntimeState.Serving &&
        descriptor.objectRole === ZLinkObjectRole.Server &&
        descriptor.placementWeight > 0 &&
        !routingIdsEqual(descriptor.rid, excludedNodeRid) &&
        !excludedCandidateRids.has(encodeRoutingIdStorageHex(descriptor.rid)) &&
        capacity.active + capacity.reserved < capacity.limit &&
        descriptor.objectCapabilities.some(
          (candidate) => candidate.objectKind === 'actor' && candidate.stableType === actorType
        )
      );
    });
    if (candidates.length === 0) return undefined;
    const totalWeight = candidates.reduce(
      (total, candidate) => total + BigInt(candidate.placementWeight),
      0n
    );
    let ticket = await this.lane.run(() => this.takeActorPlacementTicket(totalWeight));
    for (const candidate of candidates) {
      const weight = BigInt(candidate.placementWeight);
      if (ticket < weight) return candidate.rid;
      ticket -= weight;
    }
    return candidates[candidates.length - 1]?.rid;
  }

  private requireRouteLookup(): void {
    if (this.options.admissionOpen?.() === false)
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        'A new route lookup requires Location owner admission.'
      );
  }

  async resolveRoute(
    key: ZLinkRouteLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkRouteLocation | undefined> {
    this.requireRouteLookup();
    const row = await this.liveRows.resolve(
      await this.options.stores.routeStore.resolveRoute(key, signal),
      (candidate, signal) => this.options.leaseTracker.isOwnerLive(candidate.ownerId, signal),
      signal
    );
    if (row === undefined) {
      this.options.events?.routeResolveMiss(key);
      return undefined;
    }
    return row;
  }

  async resolveSpotRef(
    meshName: string,
    spotId: RoutingId,
    signal?: AbortSignal
  ): Promise<ResolvedSpotHandle | undefined> {
    const row = await this.resolveSpotRow({ meshName, spotId }, signal);
    if (row !== undefined) {
      if (row.spotGeneration <= 0n) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          `SPOT '${spotId}' location row has no valid Core lifecycle generation.`
        );
      }
      return {
        meshName: row.meshName,
        nodeRid: String(row.ownerNodeRid),
        spotId: String(row.spotId),
        spotKind: row.spotKind,
        spotGeneration: row.spotGeneration,
        targetNodeState: await this.resolveMeshNodeState(
          row.meshName,
          row.ownerNodeRid,
          row.ownerNodeGeneration,
          signal
        )
      };
    }
    const entrySpot = await resolveEntrySpotPeerInMeshes(this, spotId, [meshName], signal);
    if (entrySpot !== undefined) {
      return {
        meshName: entrySpot.meshName,
        nodeRid: String(entrySpot.nodeRid),
        spotId: entrySpot.spotId,
        spotKind: ZLinkSpotKind.Entry,
        targetNodeState: ZLinkFrameworkRuntimeState.Serving
      };
    }
    return undefined;
  }

  async resolveSpotHandle(
    meshName: string,
    spotId: RoutingId,
    signal?: AbortSignal
  ): Promise<SpotHandle | undefined> {
    const initial = await this.resolveSpotRef(meshName, spotId, signal);
    if (initial === undefined) return undefined;
    return createSpotHandle(String(spotId), initial, (refreshSignal) =>
      this.resolveSpotRef(meshName, spotId, refreshSignal)
    );
  }

  async resolveActorSpotRef(
    meshName: string,
    actorId: string,
    signal?: AbortSignal
  ): Promise<ResolvedSpotHandle | undefined> {
    const row = await this.resolveActorRow({ meshName, actorId }, signal);
    if (row === undefined) {
      return undefined;
    }
    const spotId = row.spotKind === ZLinkSpotKind.Entry ? row.ownerNodeRid : row.spotId;
    return {
      meshName: row.meshName,
      nodeRid: String(row.ownerNodeRid),
      spotId: String(spotId),
      spotKind: row.spotKind,
      spotGeneration: row.spotGeneration
    };
  }

  async resolveActorRef(actorId: string, signal?: AbortSignal): Promise<ActorRef | undefined> {
    // Find observes the current authority; only a request resolution reads or writes the route cache.
    const direct = await this.readDirectActorRoute(actorId, signal, false, this.cacheEpoch);
    if (direct.kind === 'ready') {
      return {
        ...direct.route.actorRef,
        ownershipGeneration: direct.route.authorityOwnerGeneration,
        ownerLeaseGeneration: direct.route.ownerLeaseGeneration
      } as ActorRef;
    }
    if (direct.kind === 'owner_unavailable') return undefined;
    // An authority row is the canonical Actor location. If it exists but is
    // not active or its owner lease is expired, the legacy location projection
    // must not resurrect a stale route while recovery is pending.
    const authority = await this.options.stores.authorityStore.readAuthority(
      encodeAuthorityKey('actor', actorId),
      signal
    );
    if (authority.kind === 'snapshot') {
      return undefined;
    }
    return (await this.resolveActorRow({ meshName: '', actorId }, signal))?.actorRef;
  }

  async resolveDirectActorRoute(
    actorId: string,
    signal?: AbortSignal,
    deadlineMs?: number,
    requestOperation?: PendingOperation<unknown>
  ): Promise<ZLinkDirectActorRouteResolution> {
    const cacheEpoch = this.cacheEpoch;
    const cached = await this.lane.run(() => this.getCachedCore(this.directActorRoutes, actorId));
    if (cached?.fresh === true) return { kind: 'ready', route: cached.row };
    this.requireRouteLookup();
    try {
      const resolving = this.readDirectActorRoute(actorId, signal, true, cacheEpoch);
      const result =
        requestOperation === undefined
          ? (remainingActorRequestTimeout(actorId, deadlineMs),
            await awaitWithAbort(resolving, signal))
          : await resolving;
      if (result.kind !== 'ready' && cached !== undefined) {
        await this.lane.run(() => {
          if (this.directActorRoutes.get(actorId) === cached.entry) {
            this.directActorRoutes.delete(actorId);
          }
        });
      }
      return result;
    } catch (error) {
      if (
        cached !== undefined &&
        this.cacheEpoch === cacheEpoch &&
        this.canUseStaleOnFailure(cached.entry, error, signal)
      ) {
        return { kind: 'ready', route: cached.row };
      }
      throw error;
    }
  }

  async readActorSessionBindingRoute(
    actor: ActorRef,
    signal?: AbortSignal
  ): Promise<ZLinkResolvedActorRoute> {
    const cacheEpoch = this.cacheEpoch;
    this.requireRouteLookup();
    const current = await this.options.stores.authorityStore.readAuthority(
      encodeAuthorityKey('actor', actor.actorId),
      signal
    );
    if (current.kind === 'missing') {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.NotFound,
        `Actor '${actor.actorId}' authority was not found.`
      );
    }
    const resolution = await this.projectDirectActorRoute(
      actor.actorId,
      current,
      signal,
      true,
      cacheEpoch
    );
    if (
      resolution.kind === 'ready' &&
      resolution.route.actorRef.objectGeneration !== actor.objectGeneration
    ) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.InvalidOperation,
        `Actor '${actor.actorId}' binding ObjectGeneration differs from the current Actor.`
      );
    }
    if (
      resolution.kind !== 'ready' ||
      !routingIdsEqual(resolution.route.actorRef.nodeRid, actor.nodeRid) ||
      resolution.route.meshName !== actor.meshName
    ) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Actor '${actor.actorId}' binding route is unavailable.`
      );
    }
    return resolution.route;
  }

  private async readDirectActorRoute(
    actorId: string,
    signal: AbortSignal | undefined,
    cache: boolean,
    cacheEpoch: number
  ): Promise<ZLinkDirectActorRouteResolution> {
    const current = await this.options.stores.authorityStore.readAuthority(
      encodeAuthorityKey('actor', actorId),
      signal
    );
    return current.kind === 'missing'
      ? { kind: 'missing' }
      : await this.projectDirectActorRoute(actorId, current, signal, cache, cacheEpoch);
  }

  private async projectDirectActorRoute(
    actorId: string,
    current: ZLinkAuthoritySnapshot,
    signal: AbortSignal | undefined,
    cache: boolean,
    cacheEpoch: number
  ): Promise<ZLinkDirectActorRouteResolution> {
    if (current.allocation.state !== 'active') {
      return { kind: 'missing' };
    }
    const decoded = decodeActorAuthorityIdentity(current.payload, current.objectGeneration);
    if (decoded.state !== 'ready') return { kind: 'missing' };
    const currentOwner = {
      ownerId: current.ownerId,
      leaseGeneration: current.ownerLeaseGeneration
    };
    const leaseWindow = await readOwnerTokenLeaseWindow(
      this.options.leaseTracker,
      currentOwner,
      this.monotonicNowMs,
      signal
    );
    const leaseDeadlineMs = leaseWindow.deadlineMs;
    if (!leaseWindow.live) {
      const unavailable = {
        kind: 'owner_unavailable' as const,
        authorityGeneration: current.authorityOwnerGeneration,
        remainingLeaseMs: 0
      };
      if (isRelocationDebugEnabled()) {
        emitActorOwnerLeaseObservation(
          {
            actorId,
            authorityGeneration: unavailable.authorityGeneration,
            remainingLeaseMs: 0,
            decision: 'owner_unavailable'
          },
          this.options.diagnosticLease
        );
      }
      return unavailable;
    }
    if (
      decoded.actor.actorId !== actorId ||
      decoded.actor.objectGeneration !== current.objectGeneration
    ) {
      const route = await this.cacheDirectActorRoute(
        actorId,
        projectCanonicalActorRoute(current, actorId),
        leaseDeadlineMs,
        cache,
        leaseWindow.leaseExpiresAt,
        cacheEpoch
      );
      return route === undefined ? { kind: 'missing' } : { kind: 'ready', route };
    }
    const route: ZLinkResolvedActorRoute = {
      meshName: current.allocation.descriptor.meshName,
      actorRef: {
        ...decoded.actor,
        meshName: current.allocation.descriptor.meshName,
        nodeRid: current.allocation.descriptor.rid
      },
      actorType: decoded.actorType,
      ownerNodeGeneration: current.allocation.descriptorLifecycleGeneration,
      ownerId: currentOwner.ownerId,
      ownerLeaseGeneration: currentOwner.leaseGeneration,
      authorityOwnerGeneration: current.authorityOwnerGeneration,
      authorityStoreVersion: current.storeVersion.value,
      ...(decoded.spotKind === ZLinkSpotKind.User
        ? { spotId: decoded.spotId, spotGeneration: decoded.spotGeneration }
        : {})
    };
    const leaseExpiresAt = leaseWindow.leaseExpiresAt;
    const cachedRoute = await this.cacheDirectActorRoute(
      actorId,
      route,
      leaseDeadlineMs,
      cache,
      leaseExpiresAt,
      cacheEpoch
    );
    return cachedRoute === undefined ? { kind: 'missing' } : { kind: 'ready', route: cachedRoute };
  }

  private async cacheDirectActorRoute(
    actorId: string,
    route: ZLinkResolvedActorRoute | undefined,
    leaseDeadlineMs: number,
    cache: boolean,
    leaseExpiresAt: Date | undefined,
    cacheEpoch: number
  ): Promise<ZLinkResolvedActorRoute | undefined> {
    return await this.lane.run(() => {
      if (route === undefined) return undefined;
      if (this.cacheEpoch !== cacheEpoch) return route;
      const maxAgeMs =
        this.options.routeCacheMaxAgeMs ?? zlinkDefaultLocationOptions.routeCacheMaxAgeMs;
      if (cache && maxAgeMs > 0) {
        const now = this.monotonicNowMs();
        if (
          leaseExpiresAt !== undefined &&
          this.options.hasStoreTimeReached?.(leaseExpiresAt) === true
        ) {
          return route;
        }
        if (this.options.hasStoreTimeReached !== undefined || leaseDeadlineMs > now) {
          this.directActorRoutes.set(actorId, {
            row: route,
            expiresAtMs:
              this.options.hasStoreTimeReached !== undefined
                ? now + maxAgeMs
                : Math.min(now + maxAgeMs, leaseDeadlineMs),
            storeVersion: route.authorityStoreVersion,
            leaseExpiresAt
          });
        }
      }
      return route;
    });
  }

  observeActorAuthorityVersion(actorId: string, storeVersion: string): void {
    const cached = this.directActorRoutes.get(actorId);
    if (cached !== undefined && cached.storeVersion !== storeVersion) {
      this.directActorRoutes.delete(actorId);
    }
  }

  async resolveActorSpotHandle(
    meshName: string,
    actorId: string,
    signal?: AbortSignal
  ): Promise<SpotHandle | undefined> {
    const initial = await this.resolveActorSpotRef(meshName, actorId, signal);
    if (initial === undefined) return undefined;
    return createSpotHandle(initial.spotId, initial, (refreshSignal) =>
      this.resolveActorSpotRef(meshName, actorId, refreshSignal)
    );
  }

  async resolveSpotRow(
    key: ZLinkSpotLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkSpotLocation | undefined> {
    const cacheEpoch = this.cacheEpoch;
    const cacheKey = `${key.meshName}\u0000${String(key.spotId)}`;
    const cached = await this.lane.run(() => this.getCachedCore(this.spotRoutes, cacheKey));
    if (cached?.fresh === true) return cached.row;
    this.requireRouteLookup();
    let row: ZLinkSpotLocation | undefined;
    try {
      row = await this.liveRows.resolve(
        await this.options.stores.spotStore.resolveSpot(key, signal),
        (candidate, signal) => this.options.leaseTracker.isOwnerTokenLive(candidate, signal),
        signal
      );
    } catch (error) {
      if (
        cached !== undefined &&
        this.cacheEpoch === cacheEpoch &&
        this.canUseStaleOnFailure(cached.entry, error, signal)
      ) {
        return cached.row;
      }
      throw error;
    }
    if (row === undefined) {
      if (cached !== undefined) {
        await this.lane.run(() => {
          if (this.spotRoutes.get(cacheKey) === cached.entry) {
            this.spotRoutes.delete(cacheKey);
          }
        });
      }
      this.options.events?.spotResolveMiss(key);
      return undefined;
    }
    if (
      !(await this.cacheReady(
        this.spotRoutes,
        cacheKey,
        row,
        row.ownerId,
        row.leaseGeneration,
        signal,
        cacheEpoch
      ))
    ) {
      this.options.events?.spotResolveMiss(key);
      return undefined;
    }
    return row;
  }

  async resolveSpotRowInMeshes(
    spotId: RoutingId,
    meshNames: readonly string[],
    signal?: AbortSignal
  ): Promise<ZLinkSpotLocation | undefined> {
    for (const meshName of meshNames) {
      const row = await this.resolveSpotRow({ meshName, spotId }, signal);
      if (row !== undefined) {
        return row;
      }
    }
    return undefined;
  }

  async resolveMeshNodeState(
    meshName: string,
    nodeRid: RoutingId,
    expectedLifecycleGeneration?: bigint,
    signal?: AbortSignal
  ): Promise<ZLinkFrameworkRuntimeState | undefined> {
    const descriptor = (
      await listAllMeshNodeDescriptors(this.options.stores.locationStore, meshName, signal)
    ).find(
      (candidate) =>
        routingIdsEqual(candidate.rid, nodeRid) &&
        (expectedLifecycleGeneration === undefined ||
          candidate.lifecycleGeneration === expectedLifecycleGeneration)
    );
    return descriptor?.state;
  }

  async resolveActorRow(
    key: ZLinkActorLocationKey,
    signal?: AbortSignal
  ): Promise<ZLinkActorLocation | undefined> {
    const cacheEpoch = this.cacheEpoch;
    const cacheKey = `${key.meshName}\u0000${key.actorId}`;
    const cached = await this.lane.run(() => this.getCachedCore(this.actorRoutes, cacheKey));
    if (cached?.fresh === true) return cached.row;
    this.requireRouteLookup();
    const meshNames =
      key.meshName.length === 0 ? (this.options.spotMeshNames ?? []) : [key.meshName];
    let row: ZLinkActorLocation | undefined;
    try {
      let stored: ZLinkActorLocation | undefined;
      for (const meshName of meshNames) {
        stored = await this.options.stores.actorStore.resolveActor(
          {
            meshName,
            actorId: key.actorId
          },
          signal
        );
        if (stored !== undefined) break;
      }
      row = await this.liveRows.resolve(
        stored,
        (candidate, signal) => this.options.leaseTracker.isOwnerTokenLive(candidate, signal),
        signal,
        (candidate) =>
          candidate.actorRef.objectGeneration > 0n &&
          candidate.ownerNodeGeneration > 0n &&
          candidate.membershipEpoch > 0n
      );
    } catch (error) {
      if (
        cached !== undefined &&
        this.cacheEpoch === cacheEpoch &&
        this.canUseStaleOnFailure(cached.entry, error, signal)
      ) {
        return cached.row;
      }
      throw error;
    }
    if (row === undefined) {
      if (cached !== undefined) {
        await this.lane.run(() => {
          if (this.actorRoutes.get(cacheKey) === cached.entry) {
            this.actorRoutes.delete(cacheKey);
          }
        });
      }
      this.options.events?.actorResolveMiss(key);
      return undefined;
    }
    if (
      !(await this.cacheReady(
        this.actorRoutes,
        cacheKey,
        row,
        row.ownerId,
        row.leaseGeneration,
        signal,
        cacheEpoch
      ))
    ) {
      this.options.events?.actorResolveMiss(key);
      return undefined;
    }
    return row;
  }

  invalidateActorRoute(actorId: string, meshName = ''): void {
    this.directActorRoutes.delete(actorId);
    if (meshName.length > 0) {
      this.actorRoutes.delete(`${meshName}\u0000${actorId}`);
      return;
    }
    for (const key of this.actorRoutes.keys()) {
      if (key.endsWith(`\u0000${actorId}`)) this.actorRoutes.delete(key);
    }
  }

  invalidateActorRouteIfMatches(fence: ZLinkActorRouteInvalidationFence): boolean {
    let invalidated = false;
    const direct = this.directActorRoutes.get(fence.actorId);
    if (direct !== undefined && directActorRouteMatchesFence(direct.row, fence)) {
      this.directActorRoutes.delete(fence.actorId);
      invalidated = true;
    }
    for (const [key, cached] of this.actorRoutes) {
      if (legacyActorRouteMatchesFence(cached.row, fence)) {
        this.actorRoutes.delete(key);
        invalidated = true;
      }
    }
    return invalidated;
  }

  invalidateSpotRoute(spotId: SpotId, meshName?: string): void {
    if (meshName !== undefined) {
      this.spotRoutes.delete(`${meshName}\u0000${spotId}`);
    } else {
      for (const key of this.spotRoutes.keys()) {
        if (key.endsWith(`\u0000${spotId}`)) this.spotRoutes.delete(key);
      }
    }
    for (const [key, cached] of this.actorRoutes) {
      if (
        cached.row.spotId === spotId &&
        (meshName === undefined || cached.row.meshName === meshName)
      )
        this.actorRoutes.delete(key);
    }
  }

  invalidateSpotRouteIfMatches(fence: ZLinkSpotRouteInvalidationFence): boolean {
    let invalidated = false;
    for (const [key, cached] of this.spotRoutes) {
      if (spotRouteMatchesFence(cached.row, fence)) {
        this.spotRoutes.delete(key);
        invalidated = true;
      }
    }
    for (const [key, cached] of this.actorRoutes) {
      if (actorEnclosingSpotMatchesFence(cached.row, fence)) {
        this.actorRoutes.delete(key);
        invalidated = true;
      }
    }
    return invalidated;
  }

  private takeActorPlacementTicket(totalWeight: bigint): bigint {
    const ticket = this.nextActorPlacement % totalWeight;
    this.nextActorPlacement++;
    return ticket;
  }

  clearCache(): void {
    this.cacheEpoch++;
    this.actorRoutes.clear();
    this.directActorRoutes.clear();
    this.spotRoutes.clear();
  }

  private canUseStaleOnFailure<TRow>(
    entry: CachedReadyRoute<TRow>,
    error: unknown,
    signal?: AbortSignal
  ): boolean {
    if (!isStoreCommunicationFailure(error, signal)) return false;
    return (
      entry.leaseExpiresAt === undefined ||
      this.options.hasStoreTimeReached?.(entry.leaseExpiresAt) !== true
    );
  }

  private getCachedCore<TRow>(
    cache: Map<string, CachedReadyRoute<TRow>>,
    key: string
  ):
    | { readonly row: TRow; readonly entry: CachedReadyRoute<TRow>; readonly fresh: boolean }
    | undefined {
    const entry = cache.get(key);
    if (entry === undefined) return undefined;
    if (
      entry.leaseExpiresAt !== undefined &&
      this.options.hasStoreTimeReached?.(entry.leaseExpiresAt) === true
    ) {
      cache.delete(key);
      return undefined;
    }
    if (this.monotonicNowMs() < entry.expiresAtMs || this.options.isStoreReachable?.() === false) {
      return { row: entry.row, entry, fresh: true };
    }
    return { row: entry.row, entry, fresh: false };
  }

  private async cacheReady<TRow>(
    cache: Map<string, CachedReadyRoute<TRow>>,
    key: string,
    row: TRow,
    ownerId: string,
    ownerLeaseGeneration: bigint,
    signal: AbortSignal | undefined,
    cacheEpoch: number
  ): Promise<boolean> {
    const maxAgeMs =
      this.options.routeCacheMaxAgeMs ?? zlinkDefaultLocationOptions.routeCacheMaxAgeMs;
    const owner = { ownerId, leaseGeneration: ownerLeaseGeneration };
    const {
      live,
      deadlineMs: leaseDeadlineMs,
      leaseExpiresAt
    } = await readOwnerTokenLeaseWindow(
      this.options.leaseTracker,
      owner,
      this.monotonicNowMs,
      signal
    );
    if (maxAgeMs <= 0) return live;
    return await this.lane.run(() => {
      if (!live) return false;
      if (this.cacheEpoch !== cacheEpoch) return true;
      const now = this.monotonicNowMs();
      if (
        leaseExpiresAt !== undefined &&
        this.options.hasStoreTimeReached?.(leaseExpiresAt) === true
      ) {
        return false;
      }
      if (this.options.hasStoreTimeReached === undefined && leaseDeadlineMs <= now) {
        return false;
      }
      cache.set(key, {
        row,
        expiresAtMs:
          this.options.hasStoreTimeReached !== undefined
            ? now + maxAgeMs
            : Math.min(now + maxAgeMs, leaseDeadlineMs),
        leaseExpiresAt
      });
      return true;
    });
  }
}

function directActorRouteMatchesFence(
  route: ZLinkResolvedActorRoute,
  fence: ZLinkActorRouteInvalidationFence
): boolean {
  return (
    route.actorRef.actorId === fence.actorId &&
    route.actorRef.objectGeneration === fence.objectGeneration &&
    routingIdsEqual(route.actorRef.nodeRid, fence.targetNodeRid) &&
    route.ownerNodeGeneration === fence.targetNodeGeneration &&
    route.authorityOwnerGeneration === fence.authorityOwnerGeneration &&
    route.ownerLeaseGeneration === fence.ownerLeaseGeneration
  );
}

function legacyActorRouteMatchesFence(
  route: ZLinkActorLocation,
  fence: ZLinkActorRouteInvalidationFence
): boolean {
  return (
    route.actorId === fence.actorId &&
    route.actorRef.objectGeneration === fence.objectGeneration &&
    routingIdsEqual(route.actorRef.nodeRid, fence.targetNodeRid) &&
    route.ownerNodeGeneration === fence.targetNodeGeneration &&
    route.leaseGeneration === fence.ownerLeaseGeneration
  );
}

function spotRouteMatchesFence(
  route: ZLinkSpotLocation,
  fence: ZLinkSpotRouteInvalidationFence
): boolean {
  return (
    route.spotId === fence.spotId &&
    route.spotGeneration === fence.objectGeneration &&
    routingIdsEqual(route.ownerNodeRid, fence.targetNodeRid) &&
    route.ownerNodeGeneration === fence.targetNodeGeneration &&
    route.leaseGeneration === fence.ownerLeaseGeneration
  );
}

function actorEnclosingSpotMatchesFence(
  route: ZLinkActorLocation,
  fence: ZLinkSpotRouteInvalidationFence
): boolean {
  return (
    route.spotId === fence.spotId &&
    route.spotGeneration === fence.objectGeneration &&
    routingIdsEqual(route.ownerNodeRid, fence.targetNodeRid) &&
    route.ownerNodeGeneration === fence.targetNodeGeneration &&
    route.leaseGeneration === fence.ownerLeaseGeneration
  );
}

export class DefaultZLinkLocationReadiness implements ZLinkLocationReadiness {
  constructor(private readonly query: ZLinkLocationRuntimeQuery) {}

  async isPeerReady(
    meshName: string,
    role: ZLinkLocationRole,
    nodeRid?: RoutingId,
    signal?: AbortSignal
  ): Promise<boolean> {
    try {
      void role;
      const page = await this.query.listTopology(
        {
          meshName,
          nodeRid,
          state: ZLinkLocationTopologyState.Ready
        },
        undefined,
        signal
      );
      return page.items.length > 0;
    } catch {
      return false;
    }
  }
}

export class ZLinkLocationSpotRouteResolver implements ZLinkSpotRouteResolver {
  constructor(
    private readonly rows: ZLinkStoreLocationResolvers,
    private readonly meshNames: readonly string[],
    private readonly routerChannelIdForMesh: (meshName: string) => string = (meshName) => meshName,
    private readonly resolveLocalSpot?: (spotId: RoutingId) => ZLinkSpotRouteTarget | undefined
  ) {}

  async resolve(spotId: RoutingId, signal?: AbortSignal): Promise<ZLinkSpotRouteTarget> {
    const row = await this.rows.resolveSpotRowInMeshes(spotId, this.meshNames, signal);
    if (row !== undefined) {
      if (row.spotGeneration <= 0n) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          `SPOT '${spotId}' location row has no valid Core lifecycle generation.`
        );
      }
      return {
        routerChannelId: this.routerChannelIdForMesh(row.meshName),
        targetNodeRid: row.ownerNodeRid,
        spotId: row.spotId,
        spotKind: row.spotKind,
        targetSpotGeneration: row.spotGeneration,
        ownerLeaseGeneration: row.leaseGeneration,
        targetNodeState: await this.rows.resolveMeshNodeState(
          row.meshName,
          row.ownerNodeRid,
          row.ownerNodeGeneration,
          signal
        )
      };
    }
    const local = this.resolveLocalSpot?.(spotId);
    if (local !== undefined) {
      return local;
    }
    const entrySpot = await resolveEntrySpotPeerInMeshes(this.rows, spotId, this.meshNames, signal);
    if (entrySpot !== undefined) {
      return {
        routerChannelId: this.routerChannelIdForMesh(entrySpot.meshName),
        targetNodeRid: entrySpot.nodeRid,
        spotId: entrySpot.spotId,
        spotKind: ZLinkSpotKind.Entry,
        targetSpotGeneration: entrySpot.targetNodeGeneration,
        targetNodeGeneration: entrySpot.targetNodeGeneration,
        authorityOwnerGeneration: entrySpot.targetNodeGeneration,
        targetOwnerId: entrySpot.targetOwnerId,
        ownerLeaseGeneration: entrySpot.ownerLeaseGeneration,
        targetNodeState: ZLinkFrameworkRuntimeState.Serving
      };
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
      `SPOT '${spotId}' has no live location row in any registered spot mesh.`
    );
  }

  invalidate(spotId: RoutingId): void {
    this.rows.invalidateSpotRoute(String(spotId));
  }
}

export class ZLinkAuthoritySpotRouteResolver implements ZLinkSpotRouteResolver {
  private readonly lane = new ZLinkStateLane();
  private readonly cache = new Map<string, CachedReadyRoute<ZLinkSpotRouteTarget>>();
  private readonly routeEpochs = new Map<string, number>();
  private readonly activeResolutions = new Map<string, number>();
  private cacheEpoch = 0;

  constructor(
    private readonly store: ZLinkAuthorityStore,
    private readonly routerChannelIdForMesh: (meshName: string) => string,
    private readonly fallback?: ZLinkSpotRouteResolver,
    private readonly leaseTracker?: ZLinkOwnerLeaseTracker,
    private readonly routeCacheMaxAgeMs = zlinkDefaultLocationOptions.routeCacheMaxAgeMs,
    private readonly monotonicNowMs: () => number = () => performance.now(),
    private readonly targetNodeStateResolver?: (
      meshName: string,
      nodeRid: RoutingId,
      expectedLifecycleGeneration: bigint,
      signal?: AbortSignal
    ) => Promise<ZLinkFrameworkRuntimeState | undefined>,
    private readonly isStoreReachable?: () => boolean,
    private readonly hasStoreTimeReached?: (storeTime: Date) => boolean
  ) {}

  clearCache(): void {
    this.cacheEpoch++;
    this.cache.clear();
  }

  resolve(
    spotId: RoutingId,
    signal: AbortSignal | undefined,
    instanceIntent: true
  ): Promise<ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute>;
  resolve(spotId: RoutingId, signal?: AbortSignal): Promise<ZLinkSpotRouteTarget>;
  async resolve(
    spotId: RoutingId,
    signal?: AbortSignal,
    instanceIntent?: true
  ): Promise<ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute> {
    const key = String(spotId);
    const prepared = await this.lane.run(() => this.beginResolutionCore(key));
    let cacheTarget: ZLinkSpotRouteTarget | undefined;
    let leaseDeadlineMs: number | undefined;
    let leaseExpiresAt: Date | undefined;
    let confirmedMiss = false;
    try {
      if (prepared.cached !== undefined) return prepared.cached;

      const authorityKey = encodeAuthorityKey('user_spot', key);
      let current = await this.store.readAuthority(authorityKey, signal);
      while (
        instanceIntent === true &&
        current.kind === 'snapshot' &&
        decodeServiceInstanceAuthorityPayload(
          serviceRelocationAuthorityApplicationPayload(current.payload)
        )?.state === 'coldActivating'
      ) {
        const creatingVersion = current.storeVersion.value;
        do {
          await waitForAuthorityChange(signal);
          current = await this.store.readAuthority(authorityKey, signal);
        } while (current.kind === 'snapshot' && current.storeVersion.value === creatingVersion);
      }
      if (current.kind === 'snapshot' && current.allocation.state === 'active') {
        const authorityPayload = serviceRelocationAuthorityApplicationPayload(current.payload);
        const ready = decodeServiceReadySpotAuthority(authorityPayload);
        const closing = decodeServiceClosingSpotAuthority(authorityPayload);
        const decoded = ready ?? closing;
        if (
          decoded !== undefined &&
          decoded.spotId === String(spotId) &&
          decoded.ownerId === current.ownerId &&
          decoded.ownerLeaseGeneration === current.ownerLeaseGeneration
        ) {
          const owner = {
            ownerId: current.ownerId,
            leaseGeneration: current.ownerLeaseGeneration
          };
          let ownerLive = true;
          if (this.leaseTracker !== undefined) {
            const window = await readOwnerTokenLeaseWindow(
              this.leaseTracker,
              owner,
              this.monotonicNowMs,
              signal
            );
            ownerLive = window.live;
            leaseDeadlineMs = window.deadlineMs;
            leaseExpiresAt = window.leaseExpiresAt;
          }
          if (
            !ownerLive ||
            (leaseExpiresAt !== undefined && this.hasStoreTimeReached?.(leaseExpiresAt) === true) ||
            (this.hasStoreTimeReached === undefined &&
              leaseDeadlineMs !== undefined &&
              leaseDeadlineMs <= this.monotonicNowMs())
          ) {
            confirmedMiss = true;
            if (instanceIntent === true && ready?.kind === 'instance_spot') {
              return {
                kind: 'coldActivation',
                spotId,
                spotKind: ZLinkSpotKind.Instance,
                meshName: ready.ownerMeshName,
                stableType: ready.stableType,
                allocation: current.allocation
              };
            }
            throw new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.Unavailable,
              `SPOT '${spotId}' Ready authority owner lease is unavailable.`
            );
          }
          const target: ZLinkSpotRouteTarget = {
            authorityState: ready === undefined ? 'closing' : 'ready',
            routerChannelId: this.routerChannelIdForMesh(decoded.ownerMeshName),
            targetNodeRid: decoded.ownerNodeRid,
            spotId,
            spotKind:
              decoded.kind === 'instance_spot' ? ZLinkSpotKind.Instance : ZLinkSpotKind.User,
            stableType: decoded.stableType,
            targetSpotGeneration: current.objectGeneration,
            targetNodeGeneration: current.allocation.descriptorLifecycleGeneration,
            authorityOwnerGeneration: current.authorityOwnerGeneration,
            targetOwnerId: current.ownerId,
            ownerLeaseGeneration: current.ownerLeaseGeneration,
            authorityStoreVersion: current.storeVersion.value,
            targetNodeState: await this.targetNodeStateResolver?.(
              decoded.ownerMeshName,
              decoded.ownerNodeRid,
              current.allocation.descriptorLifecycleGeneration,
              signal
            )
          };
          if (ready !== undefined) cacheTarget = target;
          return target;
        }
      }

      confirmedMiss = true;
      if (current.kind === 'snapshot') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          `SPOT '${spotId}' authority has not crossed the Ready barrier.`
        );
      }
      if (this.fallback !== undefined) {
        return await this.fallback.resolve(spotId, signal);
      }
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
        `SPOT '${spotId}' has no Ready authority.`
      );
    } catch (error) {
      if (
        !confirmedMiss &&
        prepared.stale !== undefined &&
        this.cacheEpoch === prepared.cacheEpoch &&
        isStoreCommunicationFailure(error, signal) &&
        !(
          prepared.stale.leaseExpiresAt !== undefined &&
          this.hasStoreTimeReached?.(prepared.stale.leaseExpiresAt) === true
        )
      ) {
        return prepared.stale.row;
      }
      throw error;
    } finally {
      await this.lane.run(() => {
        try {
          if (cacheTarget !== undefined) {
            this.cacheResolutionCore(
              key,
              prepared.epoch,
              prepared.cacheEpoch,
              cacheTarget,
              leaseDeadlineMs,
              leaseExpiresAt
            );
          } else if (
            confirmedMiss &&
            prepared.stale !== undefined &&
            this.cache.get(key) === prepared.stale
          ) {
            this.cache.delete(key);
          }
        } finally {
          this.finishResolutionCore(key);
        }
      });
    }
  }

  invalidate(spotId: RoutingId): void {
    const key = String(spotId);
    this.lane.tryPost(() => this.invalidateCore(key));
    this.fallback?.invalidate?.(spotId);
  }

  observeAuthorityVersion(spotId: RoutingId, storeVersion: string): void {
    this.lane.tryPost(() => this.invalidateCore(String(spotId), storeVersion));
  }

  invalidateIfMatches(used: ZLinkSpotRouteTarget): void {
    if (used.authorityStoreVersion === undefined) return;
    this.lane.tryPost(() => {
      const key = String(used.spotId);
      const cached = this.cache.get(key)?.row;
      if (
        cached !== undefined &&
        cached.authorityStoreVersion === used.authorityStoreVersion &&
        cached.targetSpotGeneration === used.targetSpotGeneration &&
        routingIdsEqual(cached.targetNodeRid, used.targetNodeRid) &&
        cached.targetNodeGeneration === used.targetNodeGeneration &&
        cached.authorityOwnerGeneration === used.authorityOwnerGeneration &&
        cached.targetOwnerId === used.targetOwnerId &&
        cached.ownerLeaseGeneration === used.ownerLeaseGeneration
      ) {
        this.invalidateCore(key);
      }
    });
  }

  private invalidateCore(key: string, observedStoreVersion?: string): void {
    // Current authority observations are ordered by the Store operation that
    // produced them. Provider-issued versions can only be compared for equality.
    if (
      observedStoreVersion === undefined ||
      this.cache.get(key)?.storeVersion !== observedStoreVersion
    ) {
      this.cache.delete(key);
    }
    if (this.activeResolutions.has(key)) {
      this.routeEpochs.set(key, this.currentEpochCore(key) + 1);
    } else {
      this.routeEpochs.delete(key);
    }
  }

  private beginResolutionCore(key: string): {
    readonly epoch: number;
    readonly cacheEpoch: number;
    readonly cached?: ZLinkSpotRouteTarget;
    readonly stale?: CachedReadyRoute<ZLinkSpotRouteTarget>;
  } {
    const cacheEpoch = this.cacheEpoch;
    const epoch = this.currentEpochCore(key);
    this.routeEpochs.set(key, epoch);
    this.activeResolutions.set(key, (this.activeResolutions.get(key) ?? 0) + 1);
    const cached = this.cache.get(key);
    if (cached === undefined) return { epoch, cacheEpoch };
    if (
      cached.leaseExpiresAt !== undefined &&
      this.hasStoreTimeReached?.(cached.leaseExpiresAt) === true
    ) {
      this.cache.delete(key);
      return { epoch, cacheEpoch };
    }
    if (this.monotonicNowMs() < cached.expiresAtMs || this.isStoreReachable?.() === false) {
      return { epoch, cacheEpoch, cached: cached.row };
    }
    return { epoch, cacheEpoch, stale: cached };
  }

  private cacheResolutionCore(
    key: string,
    epoch: number,
    cacheEpoch: number,
    target: ZLinkSpotRouteTarget,
    leaseDeadlineMs: number | undefined,
    leaseExpiresAt?: Date
  ): void {
    if (
      this.routeCacheMaxAgeMs <= 0 ||
      leaseDeadlineMs === undefined ||
      this.cacheEpoch !== cacheEpoch ||
      this.currentEpochCore(key) !== epoch
    ) {
      return;
    }
    if (leaseExpiresAt !== undefined && this.hasStoreTimeReached?.(leaseExpiresAt) === true) {
      return;
    }
    const now = this.monotonicNowMs();
    if (this.hasStoreTimeReached === undefined && leaseDeadlineMs <= now) {
      return;
    }
    this.cache.set(key, {
      row: target,
      expiresAtMs:
        this.hasStoreTimeReached !== undefined
          ? now + this.routeCacheMaxAgeMs
          : Math.min(now + this.routeCacheMaxAgeMs, leaseDeadlineMs),
      storeVersion: target.authorityStoreVersion,
      leaseExpiresAt
    });
  }

  private finishResolutionCore(key: string): void {
    const active = this.activeResolutions.get(key);
    if (active === undefined || active <= 1) {
      this.activeResolutions.delete(key);
      if (!this.cache.has(key)) this.routeEpochs.delete(key);
      return;
    }
    this.activeResolutions.set(key, active - 1);
  }

  private currentEpochCore(key: string): number {
    return this.routeEpochs.get(key) ?? 0;
  }
}

function isStoreCommunicationFailure(error: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted === true) return false;
  if (error instanceof ZLinkFrameworkException) {
    return error.kind === ZLinkFrameworkErrorKind.Unavailable;
  }
  return isIndeterminateLocationStoreFailure(error, signal);
}

async function readOwnerTokenLeaseWindow(
  leaseTracker: ZLinkOwnerLeaseTracker,
  owner: { readonly ownerId: string; readonly leaseGeneration: bigint },
  monotonicNowMs: () => number,
  signal?: AbortSignal
): Promise<{
  readonly live: boolean;
  readonly deadlineMs: number;
  readonly leaseExpiresAt: Date | undefined;
}> {
  const candidate = leaseTracker as {
    ownerTokenLeaseWindow?(
      owner: { readonly ownerId: string; readonly leaseGeneration: bigint },
      signal?: AbortSignal
    ): Promise<{
      readonly live: boolean;
      readonly deadlineMs: number;
      readonly leaseExpiresAt: Date | undefined;
    }>;
  };
  if (typeof candidate.ownerTokenLeaseWindow === 'function') {
    return await candidate.ownerTokenLeaseWindow(owner, signal);
  }
  const deadlineMs = await leaseTracker.ownerTokenLeaseDeadlineMs(owner, signal);
  return { live: deadlineMs > monotonicNowMs(), deadlineMs, leaseExpiresAt: undefined };
}

async function resolveEntrySpotPeerInMeshes(
  rows: Pick<ZLinkStoreLocationResolvers, 'resolveEntrySpotNode'>,
  spotId: SpotId,
  meshNames: readonly string[],
  signal?: AbortSignal
): Promise<Awaited<ReturnType<ZLinkStoreLocationResolvers['resolveEntrySpotNode']>>> {
  return await rows.resolveEntrySpotNode(spotId, meshNames, signal);
}
