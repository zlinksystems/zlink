import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import { ZLINK_DEFAULT_PUBLIC_WEIGHT } from '../../contracts/Configuration/RegistrationBuilderPolicy';
import type { ZLinkLocationOptionOverrides } from '../../contracts/Locations/Options';
import type { ZLinkPeerLocationFilter } from '../../contracts/Locations/Keys';
import type { ZLinkPeerLocationResolver } from '../../contracts/Locations/Resolvers';
import type { ZLinkDomainLocationStore as ZLinkLocationStore } from '../locations/domain-store-contract';
import type { ZLinkMeshNodeDescriptor, ZLinkPeerLocation } from '../../contracts/Locations/Rows';
import { ZLinkLocationAutoConnectType } from '../../contracts/Locations/Values';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkLocationRole
} from '../../contracts';
import type { ZLinkSpotNodeOptions } from '../configuration';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import { startOutsideStateLane, ZLinkStateLane } from '../execution/state-lane';
import { toBackendRoutingId as toBackendRoutingId } from '../routing-id';
import { discoveryAvailabilityForRuntimeState } from '../foundation/runtime-state-projections';
import { MeshPeerRuntimeState } from '../foundation/service-runtime-contracts';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import { listAllMeshNodeDescriptors } from '../locations/location-store-pages';
import {
  ZLinkLocationRuntime,
  ZLinkOwnerLeaseTracker,
  ZLinkRequestSourceResolver,
  type IZLinkAutoConnectExecutor,
  type ZLinkAutoConnectLocal,
  type ZLinkAutoConnectTarget,
  type ZLinkLocationEventSink,
  type ZLinkLocationRuntimeStores,
  type ZLinkRequestSourceFence
} from '../locations';

export interface ZLinkSpotNodeLocationAutoConnectContext {
  readonly runtime: ZLinkLocationRuntime;
  readonly stores: ZLinkLocationRuntimeStores;
  readonly options: ZLinkLocationOptionOverrides;
  readonly leaseTracker: ZLinkOwnerLeaseTracker;
  readonly resolver: ZLinkPeerLocationResolver;
  readonly requestSources: ZLinkRequestSourceResolver;
  readonly events?: ZLinkLocationEventSink;
  readonly changeStampStore?: Pick<ZLinkLocationStore, 'getMeshNodeChangeStamp'>;
  readonly detachPeerOwnerReadObserver?: () => void;
}

type ObserveLiveDescriptors = (
  meshName: string,
  descriptors: readonly ZLinkMeshNodeDescriptor[]
) => void;

export interface ZLinkSpotNodeAutoConnectCapability {
  readonly local: ZLinkAutoConnectLocal;
  readonly localRow?: ZLinkPeerLocation;
  readonly executor: IZLinkAutoConnectExecutor;
}

export function createSpotNodeLocationAutoConnectContext(
  runtime: ZLinkLocationRuntime,
  stores: ZLinkLocationRuntimeStores,
  options: ZLinkLocationOptionOverrides,
  events?: ZLinkLocationEventSink,
  observeLiveDescriptors?: ObserveLiveDescriptors,
  localOwner?: (meshName: string) => ZLinkRequestSourceFence | undefined
): ZLinkSpotNodeLocationAutoConnectContext {
  const runtimeHooks = runtime as {
    hasStoreTimeReached?(storeTime: Date): boolean;
  };
  const hasStoreTimeReached = (storeTime: Date) =>
    runtimeHooks.hasStoreTimeReached?.(storeTime) ?? false;
  const leaseTracker = new ZLinkOwnerLeaseTracker({
    store: stores.ownerLeaseStore,
    options,
    hasStoreTimeReached
  });
  // Some unit tests pass an empty stores stub when only configuring mesh publication.
  const locationStore = stores.locationStore as
    ZLinkLocationRuntimeStores['locationStore'] | undefined;
  const ownerLeaseStore = stores.ownerLeaseStore as
    ZLinkLocationRuntimeStores['ownerLeaseStore'] | undefined;
  const requestSources = new ZLinkRequestSourceResolver({
    listMeshNodes: async (meshName, signal) => {
      if (locationStore === undefined) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Location Store is required to list MeshNode descriptors.'
        );
      }
      const rows = await listAllMeshNodeDescriptors(locationStore, meshName, signal);
      return rows.map((row) => ({
        ...row,
        endpoint: normalizeEndpoint(row.endpoint)
      }));
    },
    readOwnerLease: (ownerId, signal) => {
      if (ownerLeaseStore === undefined) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Owner lease Store is required to verify MeshNode descriptors.'
        );
      }
      return ownerLeaseStore.readOwnerLease(ownerId, signal);
    },
    hasStoreTimeReached,
    ...(localOwner === undefined ? {} : { localOwner })
  });
  let detachPeerOwnerReadObserver: (() => void) | undefined;
  if (locationStore?.setPeerOwnerReadObserver !== undefined) {
    locationStore.setPeerOwnerReadObserver(requestSources);
    detachPeerOwnerReadObserver = () => {
      if (
        locationStore.getPeerOwnerReadObserver !== undefined &&
        locationStore.getPeerOwnerReadObserver() !== requestSources
      ) {
        return;
      }
      locationStore.setPeerOwnerReadObserver?.(undefined);
    };
  }
  return {
    runtime,
    stores,
    options,
    leaseTracker,
    resolver: meshDescriptorPeerResolver(requestSources, observeLiveDescriptors),
    requestSources,
    events,
    detachPeerOwnerReadObserver,
    // The opaque provider has no cross-process change notification primitive.
    // A process-local inherited stamp would hide descriptors written by peers,
    // so RouteMesh discovery polls the authoritative descriptor scan.
    changeStampStore: undefined
  };
}

export function spotNodeAutoConnectCapability(
  spotNodeName: string,
  spotNode: ZLinkSpotNodeOptions,
  node: ZLinkBackendMeshNode,
  onTargetDisconnected?: (target: ZLinkAutoConnectTarget) => void
): ZLinkSpotNodeAutoConnectCapability | undefined {
  if (spotNode.router === undefined) {
    return undefined;
  }
  // The node has already started when this capability is built. Publishing
  // the configured bind string would advertise port 0 for wildcard binds,
  // so peers must receive the concrete endpoint resolved by Core.
  const status = node.status();
  const endpoint = status.localEndpoint;
  const local: ZLinkAutoConnectLocal = {
    autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
    meshName: spotNodeName,
    role: ZLinkLocationRole.Router,
    nodeRid: toBackendRoutingId(status.routingId),
    endpoint,
    objectRole: spotNode.objectRole ?? 'none',
    hasRouteMeshServerChannel: Object.values(spotNode.meshChannels ?? {}).some(
      (channel) => channel.server === true
    )
  };
  return {
    local,
    executor: new ZLinkSpotNodeAutoConnectExecutor(node, onTargetDisconnected)
  };
}

function meshDescriptorPeerResolver(
  requestSources: ZLinkRequestSourceResolver,
  observeLiveDescriptors?: ObserveLiveDescriptors
): ZLinkPeerLocationResolver {
  return {
    async listLivePeers(
      filter: ZLinkPeerLocationFilter,
      signal?: AbortSignal
    ): Promise<readonly ZLinkPeerLocation[]> {
      if (
        filter.meshName === undefined ||
        (filter.autoConnectType !== undefined &&
          filter.autoConnectType !== ZLinkLocationAutoConnectType.RouteMesh) ||
        (filter.role !== undefined && filter.role !== ZLinkLocationRole.Router)
      ) {
        return [];
      }
      const descriptors = await requestSources.refreshLiveDescriptors(filter.meshName, signal);
      observeLiveDescriptors?.(filter.meshName, descriptors);
      return descriptors
        .map((descriptor): ZLinkPeerLocation => ({
          autoConnectType: ZLinkLocationAutoConnectType.RouteMesh,
          meshName: descriptor.meshName,
          nodeRid: descriptor.rid,
          role: ZLinkLocationRole.Router,
          endpoint: descriptor.endpoint,
          weight: ZLINK_DEFAULT_PUBLIC_WEIGHT,
          draining: descriptor.state !== ZLinkFrameworkRuntimeState.Serving,
          value: descriptor.descriptorRevision,
          ownerId: descriptor.ownerId,
          generation: descriptor.lifecycleGeneration,
          updatedAt: descriptor.updatedAt,
          metadata: {
            objectRole: descriptor.objectRole,
            hasRouteMeshServerChannel: String(Object.keys(descriptor.channelWeights).length > 0),
            descriptorRevision: descriptor.descriptorRevision.toString(),
            securityIdentity: descriptor.securityIdentity,
            hostDraining: String(
              discoveryAvailabilityForRuntimeState(descriptor.state) === 'retiring'
            )
          }
        }))
        .filter(
          (peer) =>
            (filter.nodeRid === undefined || routingIdsEqual(peer.nodeRid, filter.nodeRid)) &&
            (filter.endpoint === undefined || peer.endpoint === filter.endpoint)
        );
    }
  };
}

interface ZLinkSpotNodeConnectionIntent {
  readonly endpoint: string;
  connectionIntentId?: bigint;
}

class ZLinkSpotNodeAutoConnectExecutor implements IZLinkAutoConnectExecutor {
  private readonly lane = new ZLinkStateLane();
  private readonly connectionIntents = new Map<string, ZLinkSpotNodeConnectionIntent>();

  constructor(
    private readonly node: ZLinkBackendMeshNode,
    private readonly onTargetDisconnected?: (target: ZLinkAutoConnectTarget) => void
  ) {}

  onDisconnected(handler: (endpoint: string) => void): void {
    this.node.onPeerDisconnected?.((_nodeRoutingId, endpoint) => {
      if (endpoint !== undefined) handler(endpoint);
    });
  }

  async connect(target: ZLinkAutoConnectTarget): Promise<boolean> {
    const key = connectionKey(target);
    if (
      !this.connectionIntents.has(key) &&
      this.node.hasPeerRouteOrConnectionIntent?.(target.nodeRid, target.endpoint) === true
    )
      return false;
    const intent = await this.lane.run(() => this.prepareConnectCore(key, target.endpoint));
    if (intent === undefined) return true;
    return await startOutsideStateLane(() => this.connectPeer(target, key, intent));
  }

  disconnect(target: ZLinkAutoConnectTarget): void {
    const key = connectionKey(target);
    const intent = this.connectionIntents.get(key);
    if (intent !== undefined) {
      if (intent.connectionIntentId !== undefined) {
        this.node.removePeerConnection(intent.connectionIntentId);
      }
      this.connectionIntents.delete(key);
    }
    this.onTargetDisconnected?.(target);
  }

  admissionSnapshot(): (target: ZLinkAutoConnectTarget) => boolean {
    const admitted = new Map<bigint, Set<string>>();
    for (const peer of this.node.peers()) {
      if (peer.routingId === null || !isAdmittedPeerState(peer.state)) continue;
      let ids = admitted.get(peer.lifecycleGeneration);
      if (ids === undefined) {
        ids = new Set();
        admitted.set(peer.lifecycleGeneration, ids);
      }
      ids.add(encodeRoutingIdStorageHex(peer.routingId));
    }
    return (target) => {
      if (target.nodeRid !== undefined && this.node.retainsPeerAdmission !== undefined) {
        return this.node.retainsPeerAdmission(target.nodeRid, target.lifecycleGeneration);
      }
      const ids = admitted.get(target.lifecycleGeneration);
      return (
        ids !== undefined &&
        (target.nodeRid === undefined || ids.has(encodeRoutingIdStorageHex(target.nodeRid)))
      );
    };
  }

  retireDeferredTarget(target: ZLinkAutoConnectTarget): void {
    if (target.nodeRid !== undefined) {
      this.node.retireEndedAdmission?.(target.nodeRid, target.lifecycleGeneration);
    }
  }

  isDisconnected(target: ZLinkAutoConnectTarget): boolean {
    // A connect intent still owns transport state even when its peer has not
    // reached the admitted table yet. Shutdown must remove that intent before
    // it can treat the automatic route as disconnected.
    if (this.connectionIntents.has(connectionKey(target))) return false;
    return !this.node
      .peers()
      .some(
        (peer) =>
          peer.routingId !== null &&
          peer.endpoint === target.endpoint &&
          (target.nodeRid === undefined || routingIdsEqual(peer.routingId, target.nodeRid)) &&
          peer.lifecycleGeneration === target.lifecycleGeneration &&
          isAdmittedPeerState(peer.state)
      );
  }

  replaceNotRequired(targets: readonly ZLinkAutoConnectTarget[]): void {
    this.node.replaceDiscoveredNotRequiredPeers?.(
      targets
        .filter(
          (
            target
          ): target is ZLinkAutoConnectTarget & {
            readonly nodeRid: NonNullable<ZLinkAutoConnectTarget['nodeRid']>;
          } => target.nodeRid !== undefined
        )
        .map((target) => ({
          nodeRoutingId: target.nodeRid,
          lifecycleGeneration: target.lifecycleGeneration,
          descriptorRevision: target.descriptorRevision ?? 1n,
          endpoint: target.endpoint
        }))
    );
  }

  expectPeers(
    targets: readonly ZLinkAutoConnectTarget[],
    previous: readonly ZLinkAutoConnectTarget[]
  ): void {
    const currentKeys = new Set(targets.map((target) => target.targetKey));
    for (const target of previous) {
      if (target.nodeRid === undefined || currentKeys.has(target.targetKey)) continue;
      this.node.forgetPeer?.(target.nodeRid, target.lifecycleGeneration);
    }
    for (const target of targets) {
      if (target.nodeRid === undefined) continue;
      this.node.expectPeer?.({
        nodeRoutingId: target.nodeRid,
        endpoint: target.endpoint,
        securityIdentity: toAdmissionSecurityIdentity(target.metadata?.securityIdentity),
        lifecycleGeneration: target.lifecycleGeneration,
        hostDraining: target.metadata?.hostDraining === 'true'
      });
    }
  }

  updateLiveDiscoveryPeers(liveNodeRids: ReadonlySet<string>): void {
    this.node.updateLiveDiscoveryPeers?.(liveNodeRids);
  }

  private prepareConnectCore(
    key: string,
    endpoint: string
  ): ZLinkSpotNodeConnectionIntent | undefined {
    const current = this.connectionIntents.get(key);
    if (current !== undefined)
      return current.connectionIntentId === undefined ? current : undefined;
    const intent: ZLinkSpotNodeConnectionIntent = { endpoint };
    this.connectionIntents.set(key, intent);
    return intent;
  }

  private async connectPeer(
    target: ZLinkAutoConnectTarget,
    key: string,
    intent: ZLinkSpotNodeConnectionIntent
  ): Promise<boolean> {
    const connectionIntentId = await this.node.connectPeer({
      endpoint: target.endpoint,
      expectedRid: target.nodeRid === undefined ? undefined : toBackendRoutingId(target.nodeRid),
      expectedSecurityIdentity: toAdmissionSecurityIdentity(target.metadata?.securityIdentity),
      expectedLifecycleGeneration: target.lifecycleGeneration
    });
    const accepted = await this.lane.run(() => {
      if (this.connectionIntents.get(key) !== intent) return false;
      intent.connectionIntentId = connectionIntentId;
      return true;
    });
    if (!accepted) this.node.removePeerConnection(connectionIntentId);
    return accepted;
  }
}

function isAdmittedPeerState(state: MeshPeerRuntimeState): boolean {
  // MeshPeerRuntimeState maps a Retiring service descriptor to Serving.
  return state === MeshPeerRuntimeState.Serving || state === MeshPeerRuntimeState.Draining;
}

function connectionKey(target: ZLinkAutoConnectTarget): string {
  return `${target.nodeRid === undefined ? '' : encodeRoutingIdStorageHex(target.nodeRid)}\0${target.lifecycleGeneration}\0${target.endpoint}`;
}

// Location descriptors identify an unauthenticated transport as "plaintext";
// RouteMesh admission carries its canonical wire identity, "default". The
// expectation must use the wire value while authenticated identities remain
// exact descriptor fences.
function toAdmissionSecurityIdentity(identity: string | undefined): string | undefined {
  return identity === 'plaintext' ? 'default' : identity;
}
