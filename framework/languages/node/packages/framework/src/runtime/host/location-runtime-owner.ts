import type { StoreProviderLifetime } from '../locations/store-provider-lifetime';
import type { ZLinkAuthoritySnapshot } from '../../contracts/Locations/Authority';
import type { ZLinkLocationStore } from '../../contracts/Locations/Stores';
import type { ZLinkDiagnosticLease } from '../diagnostics/diagnostic-log';
import type { RoutingId } from '../../contracts';
import type { ZLinkRuntimeEventPublisher } from '../diagnostics';
import type { ZLinkFrameworkRegistration } from '../configuration';
import type { ZLinkChannelRuntimeManager } from '../channels';
import {
  ZLinkInMemoryProviderLocationStore,
  ZLinkLocationLifecycle,
  ZLinkLocationRuntime,
  ZLinkLocationStoreRepository,
  ZLinkLocationSpotRouteResolver,
  ZLinkOwnerLeaseTracker,
  ZLinkStoreLocationResolvers,
  type ZLinkLocationEventSink,
  type ZLinkLocationRuntimeStores,
  type ZLinkDomainLocationStore
} from '../locations';
import { ownerLeaseReleaseWaitMs } from '../locations/location-time-rules';
import { ZLinkObjectRole } from '../../contracts/Locations/Rows';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import type { ZLinkDetachedTaskRunner, ZLinkSpotNodeRuntimeManager } from '../spots';
import type { ZLinkSpotRouteResolver } from '../spots/spot-routing-internal';

export interface ZLinkLocationRuntimeOwnerOptions {
  readonly storeLifetime?: (provider: ZLinkLocationStore) => StoreProviderLifetime | undefined;
  readonly diagnosticLease?: ZLinkDiagnosticLease;
  readonly registration: ZLinkFrameworkRegistration;
  readonly runtimeEventPublisher: ZLinkRuntimeEventPublisher;
  readonly fallbackNodeRid: RoutingId;
  readonly metrics: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly monotonicNowMs?: () => number;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
  readonly shutdownSignal: () => AbortSignal | undefined;
  readonly observeActorAuthorityVersion?: (actorId: string, storeVersion: string) => void;
  readonly observeSpotAuthorityVersion?: (spotId: RoutingId, storeVersion: string) => void;
  readonly publishSpotRoute?: (spotId: RoutingId, authority: ZLinkAuthoritySnapshot) => void;
}

export interface ZLinkLocationRuntimeStopSnapshot {
  readonly runtime?: ZLinkLocationRuntime;
  readonly lifecycle?: ZLinkLocationLifecycle;
}

export class ZLinkLocationRuntimeOwner {
  stores?: ZLinkLocationRuntimeStores;
  runtime?: ZLinkLocationRuntime;
  private lifecycle?: ZLinkLocationLifecycle;
  private events?: ZLinkLocationEventSink;
  private readonly monotonicNowMs: () => number;
  private leaseTrackerState?: {
    readonly stores: ZLinkLocationRuntimeStores;
    readonly tracker: ZLinkOwnerLeaseTracker;
  };
  private spotRouteInvalidator?: (spotId: RoutingId) => void;

  constructor(private readonly options: ZLinkLocationRuntimeOwnerOptions) {
    this.monotonicNowMs = options.monotonicNowMs ?? (() => performance.now());
  }

  get currentStores(): ZLinkLocationRuntimeStores | undefined {
    return this.stores;
  }

  get currentRuntime(): ZLinkLocationRuntime | undefined {
    return this.runtime;
  }

  get currentLifecycle(): ZLinkLocationLifecycle | undefined {
    return this.lifecycle;
  }

  get currentEvents(): ZLinkLocationEventSink | undefined {
    return this.events;
  }

  get currentLeaseTracker(): ZLinkOwnerLeaseTracker | undefined {
    return this.stores === undefined ? undefined : this.leaseTracker(this.stores);
  }

  setSpotRouteInvalidator(invalidator?: (spotId: RoutingId) => void): void {
    this.spotRouteInvalidator = invalidator;
  }

  locationStore(): ZLinkDomainLocationStore | undefined {
    return this.stores?.locationStore ?? this.createAndRememberStores()?.locationStore;
  }

  ensureRuntime(primaryMeshName: string | undefined): ZLinkLocationRuntime | undefined {
    if (this.runtime !== undefined) {
      return this.runtime;
    }
    const stores = this.stores ?? this.createRuntimeStores();
    if (stores === undefined) {
      return undefined;
    }
    this.stores = stores;
    const hostsObjects = [...this.options.registration.spotNodes.values()].some(
      (node) => node.objectRole === ZLinkObjectRole.Server
    );
    const runtime = new ZLinkLocationRuntime({
      stores,
      options: this.options.registration.locations.options,
      events: this.ensureEvents(),
      leaseTracker: this.leaseTracker(stores),
      monotonicNowMs: this.monotonicNowMs,
      hostsObjects,
      metrics: this.options.metrics,
      meshNames: [...this.options.registration.spotNodes.keys()],
      leaseScopes: [
        ...[...this.options.registration.spotNodes.keys()].map((name) => ({
          kind: 'mesh' as const,
          name
        })),
        ...[...this.options.registration.channels.keys()].map((name) => ({
          kind: 'channel' as const,
          name
        }))
      ]
    });
    const relocationReplies = stores.locationStore.relocationReplies;
    if (relocationReplies !== undefined) {
      runtime.addOwnerLeaseRenewedHandler((renewal, _wasUsable, previousStoreNow) => {
        const writer = runtime.currentOwnerToken;
        if (writer === undefined || previousStoreNow === undefined) return;
        const maintenance = relocationReplies.acceptedRetentionAtHeartbeat(
          writer,
          previousStoreNow,
          renewal.storeNow,
          this.options.shutdownSignal()
        );
        if (maintenance !== undefined) {
          this.options.detachedTaskRunner.runDetached(
            'Relocation accepted reply retention',
            maintenance
          );
        }
      });
    }
    this.runtime = runtime;
    this.lifecycle = new ZLinkLocationLifecycle(
      runtime,
      stores.actorStore,
      primaryMeshName ?? '',
      stores.authorityStore,
      stores.spotStore,
      (spotId) => this.spotRouteInvalidator?.(spotId),
      this.options.observeActorAuthorityVersion,
      this.options.observeSpotAuthorityVersion,
      this.options.publishSpotRoute
    );
    return runtime;
  }

  createRefResolver(spotMeshNames: readonly string[]): ZLinkStoreLocationResolvers | undefined {
    this.ensureRuntime(spotMeshNames.length === 1 ? spotMeshNames[0] : undefined);
    const stores = this.stores;
    if (stores === undefined) {
      return undefined;
    }
    const resolver = new ZLinkStoreLocationResolvers({
      diagnosticLease: this.options.diagnosticLease?.(),
      stores: { ...stores, authorityStore: stores.locationStore },
      leaseTracker: this.leaseTracker(stores),
      events: this.events,
      spotMeshNames,
      admissionOpen: () => this.runtime?.ownerAdmissionOpen !== false,
      routeCacheMaxAgeMs: this.options.registration.locations.options.routeCacheMaxAgeMs,
      isStoreReachable: () => this.runtime?.isStoreReachable ?? true,
      hasStoreTimeReached: (storeTime) => this.hasStoreTimeReached(storeTime)
    });
    this.runtime?.onStoreReplaced(() => resolver.clearCache());
    return resolver;
  }

  createSpotRouteResolver(
    spotMeshNames: readonly string[],
    spotRouterChannelIdByMesh: (meshName: string) => string,
    resolveLocalSpot?: (
      spotId: RoutingId
    ) => import('../spots/spot-routing-internal').ZLinkSpotRouteTarget | undefined
  ): ZLinkSpotRouteResolver | undefined {
    const stores = this.stores;
    if (stores === undefined || spotMeshNames.length === 0) {
      return undefined;
    }
    const rows = new ZLinkStoreLocationResolvers({
      diagnosticLease: this.options.diagnosticLease?.(),
      stores: { ...stores, authorityStore: stores.locationStore },
      leaseTracker: this.leaseTracker(stores),
      events: this.events,
      admissionOpen: () => this.runtime?.ownerAdmissionOpen !== false,
      routeCacheMaxAgeMs: this.options.registration.locations.options.routeCacheMaxAgeMs,
      isStoreReachable: () => this.runtime?.isStoreReachable ?? true,
      hasStoreTimeReached: (storeTime) => this.hasStoreTimeReached(storeTime)
    });
    this.runtime?.onStoreReplaced(() => rows.clearCache());
    return new ZLinkLocationSpotRouteResolver(
      rows,
      spotMeshNames,
      spotRouterChannelIdByMesh,
      resolveLocalSpot
    );
  }

  createActorLocationResolver(
    spotMeshNames: readonly string[]
  ): ZLinkStoreLocationResolvers | undefined {
    const stores = this.stores;
    if (stores === undefined) {
      return undefined;
    }
    const resolver = new ZLinkStoreLocationResolvers({
      diagnosticLease: this.options.diagnosticLease?.(),
      stores: { ...stores, authorityStore: stores.locationStore },
      leaseTracker: this.leaseTracker(stores),
      events: this.events,
      spotMeshNames,
      admissionOpen: () => this.runtime?.ownerAdmissionOpen !== false,
      routeCacheMaxAgeMs: this.options.registration.locations.options.routeCacheMaxAgeMs,
      isStoreReachable: () => this.runtime?.isStoreReachable ?? true,
      hasStoreTimeReached: (storeTime) => this.hasStoreTimeReached(storeTime)
    });
    this.runtime?.onStoreReplaced(() => resolver.clearCache());
    return resolver;
  }

  ownerNodeRid(spotNodeRuntime?: ZLinkSpotNodeRuntimeManager): RoutingId {
    const primaryMeshNode = spotNodeRuntime?.primaryMeshNode;
    const spotNodeRid =
      primaryMeshNode === undefined ? undefined : String(primaryMeshNode.status().routingId);
    if (spotNodeRid !== undefined) {
      return spotNodeRid;
    }
    for (const channel of this.options.registration.channels.values()) {
      const routingId = channel.routingId ?? channel.server?.routingId;
      if (routingId !== undefined) {
        return routingId;
      }
    }
    for (const routeChannel of this.options.registration.routeChannelOptions.values()) {
      if (routeChannel.routingId !== undefined) {
        return routeChannel.routingId;
      }
    }
    for (const spotNode of this.options.registration.spotNodes.values()) {
      const routingId =
        spotNode.routingId ?? spotNode.router?.routingId ?? spotNode.pubSub?.routingId;
      if (routingId !== undefined) {
        return routingId;
      }
    }
    return this.options.fallbackNodeRid;
  }

  async startForRuntime(
    primaryMeshName: string | undefined,
    spotNodeRuntime: ZLinkSpotNodeRuntimeManager,
    channelRuntime: ZLinkChannelRuntimeManager,
    signal: AbortSignal,
    shutdownSignal: () => AbortSignal
  ): Promise<ZLinkLocationRuntime | undefined> {
    const runtime = this.ensureRuntime(primaryMeshName);
    if (runtime === undefined) {
      return undefined;
    }
    await runtime.start(this.ownerNodeRid(spotNodeRuntime), signal, shutdownSignal);
    const stores = this.currentStores;
    if (stores === undefined) {
      return runtime;
    }
    spotNodeRuntime.configureLocationAutoConnect(
      runtime,
      stores,
      this.options.registration.locations.options,
      this.currentEvents
    );
    channelRuntime.configureLocationAutoConnect(
      runtime,
      stores,
      this.options.registration.locations.options,
      this.currentEvents
    );
    return runtime;
  }

  clearForStop(): ZLinkLocationRuntimeStopSnapshot {
    const snapshot = {
      runtime: this.runtime,
      lifecycle: this.lifecycle
    };
    this.stores = undefined;
    this.runtime = undefined;
    this.lifecycle = undefined;
    this.events = undefined;
    this.leaseTrackerState = undefined;
    return snapshot;
  }

  private createRuntimeStores(): ZLinkLocationRuntimeStores | undefined {
    const locations = this.options.registration.locations;
    const releaseWaitMs = ownerLeaseReleaseWaitMs({
      ...zlinkRuntimeDefaultLocationOptions,
      ...locations.options
    });
    if (locations.useInMemoryStores) {
      const provider = new ZLinkInMemoryProviderLocationStore();
      const store = new ZLinkLocationStoreRepository(
        provider,
        undefined,
        this.options.metrics,
        this.monotonicNowMs,
        locations.options.ownerLeaseFencingMarginMs,
        undefined,
        releaseWaitMs
      );
      return {
        locationStore: store,
        authorityStore: store,
        clientServerStore: store,
        fanoutStore: store,
        peerStore: store,
        spotStore: store,
        actorStore: store,
        routeStore: store,
        ownerLeaseStore: store
      };
    }
    const provider = locations.storeInstance;
    if (provider !== undefined) {
      const store = new ZLinkLocationStoreRepository(
        provider,
        undefined,
        this.options.metrics,
        this.monotonicNowMs,
        locations.options.ownerLeaseFencingMarginMs,
        this.options.storeLifetime?.(provider),
        releaseWaitMs
      );
      return {
        locationStore: store,
        authorityStore: store,
        clientServerStore: store,
        fanoutStore: store,
        peerStore: store,
        spotStore: store,
        actorStore: store,
        routeStore: store,
        ownerLeaseStore: store
      };
    }
    return undefined;
  }

  private createAndRememberStores(): ZLinkLocationRuntimeStores | undefined {
    if (this.stores !== undefined) return this.stores;
    this.stores = this.createRuntimeStores();
    return this.stores;
  }

  private leaseTracker(stores: ZLinkLocationRuntimeStores): ZLinkOwnerLeaseTracker {
    if (this.leaseTrackerState?.stores === stores) {
      return this.leaseTrackerState.tracker;
    }
    const tracker = new ZLinkOwnerLeaseTracker({
      store: stores.ownerLeaseStore,
      options: this.options.registration.locations.options,
      monotonicNowMs: this.monotonicNowMs,
      hasStoreTimeReached: (storeTime) => this.hasStoreTimeReached(storeTime)
    });
    this.leaseTrackerState = { stores, tracker };
    return tracker;
  }

  private hasStoreTimeReached(storeTime: Date): boolean {
    const runtime = this.runtime as { hasStoreTimeReached?(time: Date): boolean } | undefined;
    return runtime?.hasStoreTimeReached?.(storeTime) ?? false;
  }

  private ensureEvents(): ZLinkLocationEventSink | undefined {
    return this.events;
  }
}
