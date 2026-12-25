import { randomBytes } from 'node:crypto';
import { ZLinkFrameworkRuntimeState } from '../../contracts';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import type { RoutingId } from '../../contracts/Common';
import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Rows';
import type {
  ZLinkLocationOwnerToken,
  ZLinkPlacementAllocation
} from './internal-location-contracts';
import type { ZLinkPlacementExclusions } from './placement-exclusions';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import { awaitWithAbort, throwIfAborted } from '../abort';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';

/** Source request owner values the first accepting owner records (Location runtime §9.3). */
export interface ZLinkRequestSourceFence {
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
}

export interface ZLinkRequestSourceResolverOptions {
  readonly listLiveMeshNodes: (
    meshName: string,
    signal?: AbortSignal
  ) => Promise<readonly ZLinkMeshNodeDescriptor[]>;
  readonly remainingOwnerTokenLeaseMs: (
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ) => Promise<number>;
  readonly monotonicNowMs?: () => number;
}

type PlacementKind = ZLinkMeshNodeDescriptor['objectCapabilities'][number]['objectKind'];

type InstancePlacement =
  | {
      readonly kind: 'selected';
      readonly stableType: string;
      readonly descriptor: ZLinkMeshNodeDescriptor;
    }
  | { readonly kind: 'unsupported' }
  | { readonly kind: 'capacity' }
  | { readonly kind: 'unavailable' };

interface PolledSource {
  readonly descriptor: ZLinkMeshNodeDescriptor;
  readonly fence: ZLinkRequestSourceFence;
  readonly leaseDeadlineMs: number;
}

interface MeshObservation {
  /** Start order of the Store read that listed the whole mesh; 0 when none did. */
  readonly read: number;
  readonly sources: Map<string, PolledSource>;
}

/**
 * Chooses the descriptor that supplies the source request owner values (Session·Actor binding
 * §4): the admitted sender's descriptor with the exact RID and node lifecycle generation whose
 * owner lease passes the Location runtime §4.1 check. Auto-connect polling keeps the live
 * descriptors here with the local lease deadline computed from the same lease read. A sender
 * missing from them is read from the Store once and kept with them. The same observation owns
 * placement (MeshNode §5.2) and wakes callers when discovery publishes new descriptors.
 */
export class ZLinkRequestSourceResolver {
  private readonly polled = new Map<string, MeshObservation>();
  private lastRead = 0;
  private lastClearedRead = 0;
  private readonly placementChanges = new Map<string, Set<() => void>>();
  private readonly monotonicNowMs: () => number;

  constructor(private readonly options: ZLinkRequestSourceResolverOptions) {
    this.monotonicNowMs = options.monotonicNowMs ?? (() => performance.now());
  }

  /** Reads and publishes the live descriptors for both scheduled discovery and placement. */
  async refreshLiveDescriptors(
    meshName: string,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    signal?.throwIfAborted();
    const read = ++this.lastRead;
    const descriptors = await awaitWithAbort(
      this.options.listLiveMeshNodes(meshName, signal),
      signal
    );
    await this.publishLiveDescriptors(meshName, descriptors, signal, read);
    return descriptors;
  }

  /** Replaces the polled descriptors of one mesh with a live descriptor listing. */
  async observeLiveDescriptors(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    signal?: AbortSignal
  ): Promise<void> {
    await this.publishLiveDescriptors(meshName, descriptors, signal, ++this.lastRead);
  }

  private async publishLiveDescriptors(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    signal: AbortSignal | undefined,
    read: number
  ): Promise<void> {
    const sources = new Map<string, PolledSource>();
    for (const descriptor of descriptors) {
      const source = await this.polledSource(descriptor, signal);
      if (source !== undefined) sources.set(encodeRoutingIdStorageHex(descriptor.rid), source);
    }
    signal?.throwIfAborted();
    // MeshNode §5.2: of overlapping reads, the one that started last saw the newest records.
    if (read <= this.lastClearedRead || read < (this.polled.get(meshName)?.read ?? 0)) return;
    this.polled.set(meshName, { read, sources });
    this.notifyPlacementChange(meshName);
  }

  /** MeshNode §5.2: selection and convergence use the same discovery observation. */
  async selectPlacement(
    meshName: string,
    kind: 'actor' | 'user_spot',
    stableType: string,
    node: ZLinkBackendMeshNode | undefined,
    signal?: AbortSignal,
    excluded?: ZLinkPlacementExclusions
  ): Promise<ZLinkMeshNodeDescriptor | undefined> {
    // An absent mesh has no discovery observation yet (startup or after clear()).
    // An observed empty snapshot already establishes that no target is available.
    if (!this.polled.has(meshName)) await this.waitForPlacementChange(meshName, signal);
    let refreshAvailable = true;
    for (;;) {
      signal?.throwIfAborted();
      const observation = this.polled.get(meshName);
      if (observation === undefined) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
          'Placement ended because the host is stopping.'
        );
      }
      const candidates = this.placementCandidates(
        this.liveDescriptors(observation),
        kind,
        stableType,
        excluded
      );
      if (candidates.length === 0) {
        if (!refreshAvailable) return undefined;
        refreshAvailable = false;
        await this.refreshLiveDescriptors(meshName, signal);
        continue;
      }
      const status = node?.status();
      const selected = selectLocationPlacementDescriptor(
        candidates.filter(
          (descriptor) =>
            descriptor.state === ZLinkFrameworkRuntimeState.Serving &&
            isPlacementTargetReady(node, status, descriptor)
        )
      );
      if (selected !== undefined) return selected;
      // Selection and subscription run synchronously in the discovery owner's event-loop turn.
      // A refresh cannot publish between the snapshot check and listener registration.
      await this.waitForPlacementChange(meshName, signal);
    }
  }

  /**
   * Spot address messaging §4.1 uses serving types before testing capacity and route readiness.
   * The room of an ended record counts as free on its own node: its release returns that room.
   */
  async selectInstancePlacement(
    meshName: string,
    requestedType: string | undefined,
    node: ZLinkBackendMeshNode,
    signal?: AbortSignal,
    ended?: ZLinkPlacementAllocation
  ): Promise<InstancePlacement> {
    let refreshAvailable = true;
    for (;;) {
      signal?.throwIfAborted();
      const serving = this.liveDescriptors(this.polled.get(meshName)).filter(
        (descriptor) =>
          descriptor.state === ZLinkFrameworkRuntimeState.Serving &&
          descriptor.objectRole === 'server'
      );
      const types = new Set(
        serving.flatMap((descriptor) =>
          descriptor.objectCapabilities
            .filter((capability) => capability.objectKind === 'instance_spot')
            .map((capability) => capability.stableType)
        )
      );
      if (requestedType === undefined && types.size > 1) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.InvalidOperation,
          'Instance Spot type is required when multiple types are registered.'
        );
      }
      const stableType = requestedType ?? types.values().next().value;
      if (stableType !== undefined && types.has(stableType)) {
        const candidates = this.placementCandidates(
          serving,
          'instance_spot',
          stableType,
          undefined,
          ended
        );
        if (candidates.length !== 0) {
          const status = node.status();
          const descriptor = selectLocationPlacementDescriptor(
            candidates.filter((candidate) => isPlacementTargetReady(node, status, candidate))
          );
          return descriptor === undefined
            ? { kind: 'unavailable' }
            : { kind: 'selected', stableType, descriptor };
        }
      }
      if (!refreshAvailable) {
        return {
          kind: stableType !== undefined && types.has(stableType) ? 'capacity' : 'unsupported'
        };
      }
      refreshAvailable = false;
      await this.refreshLiveDescriptors(meshName, signal);
    }
  }

  private liveDescriptors(observation: MeshObservation | undefined): ZLinkMeshNodeDescriptor[] {
    const now = this.monotonicNowMs();
    return [...(observation?.sources.values() ?? [])]
      .filter((source) => now < source.leaseDeadlineMs)
      .map((source) => source.descriptor);
  }

  private placementCandidates(
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    kind: PlacementKind,
    stableType: string,
    excluded?: ZLinkPlacementExclusions,
    ended?: ZLinkPlacementAllocation
  ): ZLinkMeshNodeDescriptor[] {
    return descriptors.filter((descriptor) => {
      const returned =
        ended?.descriptor.meshName === descriptor.meshName &&
        routingIdsEqual(ended.descriptor.rid, descriptor.rid)
          ? ended.capacity
          : undefined;
      const capability = descriptor.objectCapabilities.find(
        (value) => value.objectKind === kind && value.stableType === stableType
      );
      const capacity =
        kind === 'actor'
          ? descriptor.populationCapacity.actors
          : descriptor.populationCapacity.spots;
      const typeCapacity =
        kind === 'actor'
          ? undefined
          : descriptor.populationCapacity.spotTypes.find(
              (value) => value.objectKind === kind && value.stableType === stableType
            );
      return (
        descriptor.objectRole === 'server' &&
        (descriptor.state === ZLinkFrameworkRuntimeState.Serving ||
          descriptor.state === ZLinkFrameworkRuntimeState.Preparing) &&
        descriptor.placementWeight > 0 &&
        excluded?.contains(descriptor) !== true &&
        capability !== undefined &&
        (kind !== 'actor' || (descriptor.entrySpotId !== undefined && capability.entryAccepted)) &&
        (capacity.limit === 0 ||
          capacity.active + capacity.reserved - (returned?.spots ?? 0) < capacity.limit) &&
        (typeCapacity === undefined ||
          typeCapacity.limit === 0 ||
          typeCapacity.active +
            typeCapacity.reserved -
            (returned?.spotType?.stableType === stableType ? returned.spotType.count : 0) <
            typeCapacity.limit)
      );
    });
  }

  clear(): void {
    this.lastClearedRead = ++this.lastRead;
    this.polled.clear();
    for (const meshName of this.placementChanges.keys()) this.notifyPlacementChange(meshName);
  }

  private notifyPlacementChange(meshName: string): void {
    for (const notify of this.placementChanges.get(meshName) ?? []) notify();
  }

  private waitForPlacementChange(meshName: string, signal?: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
      let listeners = this.placementChanges.get(meshName);
      if (listeners === undefined) {
        listeners = new Set();
        this.placementChanges.set(meshName, listeners);
      }
      const finish = () => {
        listeners.delete(changed);
        if (listeners.size === 0) this.placementChanges.delete(meshName);
        signal?.removeEventListener('abort', aborted);
      };
      const changed = () => {
        finish();
        resolve();
      };
      const aborted = () => {
        finish();
        reject(signal?.reason);
      };
      listeners.add(changed);
      signal?.addEventListener('abort', aborted, { once: true });
      if (signal?.aborted === true) aborted();
    });
  }

  /**
   * Returns the recorded values, undefined when the sender has no live descriptor, or a promise
   * while the Store is read once for a sender the polled descriptors do not contain.
   */
  accept(
    meshName: string,
    nodeRid: RoutingId,
    nodeGeneration: bigint,
    nodeRidStorageHex: string,
    signal?: AbortSignal
  ): ZLinkRequestSourceFence | undefined | Promise<ZLinkRequestSourceFence | undefined> {
    throwIfAborted(signal);
    const known = this.polled.get(meshName)?.sources.get(nodeRidStorageHex);
    if (known !== undefined && known.fence.nodeGeneration === nodeGeneration) {
      return this.monotonicNowMs() < known.leaseDeadlineMs ? known.fence : undefined;
    }
    return this.readOnce(meshName, nodeRid, nodeGeneration, nodeRidStorageHex, signal);
  }

  private async readOnce(
    meshName: string,
    nodeRid: RoutingId,
    nodeGeneration: bigint,
    nodeRidStorageHex: string,
    signal?: AbortSignal
  ): Promise<ZLinkRequestSourceFence | undefined> {
    // The Store boundary already classifies provider failures as Unavailable. Preserve their
    // cause for the ingress error reporter, and let programming errors propagate unchanged.
    const observed = this.polled.get(meshName);
    const cleared = this.lastClearedRead;
    const descriptors = await awaitWithAbort(
      this.options.listLiveMeshNodes(meshName, signal),
      signal
    );
    const descriptor = descriptors.find(
      (value) => routingIdsEqual(value.rid, nodeRid) && value.lifecycleGeneration === nodeGeneration
    );
    const source =
      descriptor === undefined ? undefined : await this.polledSource(descriptor, signal);
    throwIfAborted(signal);
    if (source === undefined) return undefined;
    // A point read must not restore a descriptor that a later discovery publication or clear()
    // removed.
    if (this.polled.get(meshName) !== observed || this.lastClearedRead !== cleared)
      return source.fence;
    if (observed === undefined) {
      this.polled.set(meshName, { read: 0, sources: new Map([[nodeRidStorageHex, source]]) });
    } else {
      observed.sources.set(nodeRidStorageHex, source);
    }
    return source.fence;
  }

  private async polledSource(
    descriptor: ZLinkMeshNodeDescriptor,
    signal?: AbortSignal
  ): Promise<PolledSource | undefined> {
    if (
      descriptor.ownerId.length === 0 ||
      descriptor.leaseGeneration <= 0n ||
      descriptor.lifecycleGeneration <= 0n
    ) {
      return undefined;
    }
    const remainingMs = await awaitWithAbort(
      this.options.remainingOwnerTokenLeaseMs(
        { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration },
        signal
      ),
      signal
    );
    if (remainingMs <= 0) return undefined;
    return {
      descriptor,
      fence: {
        ownerId: descriptor.ownerId,
        leaseGeneration: descriptor.leaseGeneration,
        nodeRid: descriptor.rid,
        nodeGeneration: descriptor.lifecycleGeneration
      },
      leaseDeadlineMs: this.monotonicNowMs() + remainingMs
    };
  }
}

function selectLocationPlacementDescriptor(
  descriptors: readonly ZLinkMeshNodeDescriptor[]
): ZLinkMeshNodeDescriptor | undefined {
  const total = descriptors.reduce(
    (sum, descriptor) => sum + BigInt(descriptor.placementWeight),
    0n
  );
  if (total === 0n) return undefined;
  let point = randomBigIntBelow(total);
  for (const descriptor of descriptors) {
    const weight = BigInt(descriptor.placementWeight);
    if (point < weight) return descriptor;
    point -= weight;
  }
  return descriptors.at(-1);
}

function isPlacementTargetReady(
  node: ZLinkBackendMeshNode | undefined,
  localStatus: ReturnType<ZLinkBackendMeshNode['status']> | undefined,
  descriptor: ZLinkMeshNodeDescriptor
): boolean {
  if (node === undefined) return true;
  if (
    localStatus !== undefined &&
    routingIdsEqual(localStatus.routingId, descriptor.rid) &&
    localStatus.lifecycleGeneration === descriptor.lifecycleGeneration
  ) {
    return true;
  }
  return node.isPeerRouteReady?.(descriptor.rid, descriptor.lifecycleGeneration) ?? true;
}

function randomBigIntBelow(exclusiveUpperBound: bigint): bigint {
  if (exclusiveUpperBound <= 0n) {
    throw new RangeError('Random selection upper bound must be positive.');
  }
  const bitLength = exclusiveUpperBound.toString(2).length;
  const byteLength = Math.ceil(bitLength / 8);
  const highBitMask = 0xff >> (byteLength * 8 - bitLength);
  for (;;) {
    const bytes = randomBytes(byteLength);
    bytes[0] = bytes[0]! & highBitMask;
    const value = BigInt(`0x${bytes.toString('hex')}`);
    if (value < exclusiveUpperBound) return value;
  }
}
