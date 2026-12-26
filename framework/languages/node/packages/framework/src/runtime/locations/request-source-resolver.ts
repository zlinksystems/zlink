import { randomBytes } from 'node:crypto';
import { ZLinkFrameworkRuntimeState } from '../../contracts';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import type { RoutingId } from '../../contracts/Common';
import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Rows';
import type {
  ZLinkLocationOwnerToken,
  ZLinkOwnerLeaseReadResult,
  ZLinkPlacementAllocation
} from './internal-location-contracts';
import type { ZLinkPeerOwnerReadObserver, ZLinkPeerOwnerReadOrder } from './domain-store-contract';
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
  /** Raw MeshNode descriptor scan (including unverified/replaced tokens) for §4.1 polling. */
  readonly listMeshNodes?: (
    meshName: string,
    signal?: AbortSignal
  ) => Promise<readonly ZLinkMeshNodeDescriptor[]>;
  /** Exact owner lease read returning expiresAt and storeNow together (§4.1). */
  readonly readOwnerLease?: (
    ownerId: string,
    signal?: AbortSignal
  ) => Promise<ZLinkOwnerLeaseReadResult>;
  /** Confirmed Store time check from §5.1. Never inferred from a local clock. */
  readonly hasStoreTimeReached?: (storeTime: Date) => boolean;
  /** Returns this host's current owner values without reading the Store (§4.1). */
  readonly localOwner?: (meshName: string) => ZLinkRequestSourceFence | undefined;
  /** Legacy callback retained for tests that do not supply `listMeshNodes`. */
  readonly listLiveMeshNodes?: (
    meshName: string,
    signal?: AbortSignal
  ) => Promise<readonly ZLinkMeshNodeDescriptor[]>;
  /** Legacy callback retained for tests that do not supply `readOwnerLease`. */
  readonly remainingOwnerTokenLeaseMs?: (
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

interface OwnerToken {
  readonly ownerId: string;
  readonly leaseGeneration: bigint;
}

interface VerifiedOwner {
  readonly token: OwnerToken;
  readonly fence: ZLinkRequestSourceFence;
  /** Confirmed Store expiry (`ExpiresAt`) from the exact owner lease read (§4.1). */
  readonly storeExpiresAt?: Date;
  /** Used only by legacy `remainingOwnerTokenLeaseMs` callers without confirmed Store time. */
  readonly legacyDeadlineMs?: number;
}

interface PeerEntry {
  readonly meshName: string;
  readonly ridHex: string;
  readonly nodeGeneration: bigint;
  descriptor?: ZLinkMeshNodeDescriptor;
  appliedDescriptorSeq: number;
  verified?: VerifiedOwner;
  appliedLeaseSeq: number;
  inFlight?: Promise<ZLinkRequestSourceFence | undefined>;
  removed: boolean;
}

interface MeshObservation {
  /** Start order of the Store read that listed the whole mesh; 0 when none did. */
  read: number;
  readonly entries: Map<string, PeerEntry | PeerEntry[]>;
}

interface StoreState {
  readonly epoch: number;
  readonly meshes: Map<string, MeshObservation>;
  readonly peersByOwner: Map<string, Set<PeerEntry>>;
}

function createStoreState(epoch: number): StoreState {
  return { epoch, meshes: new Map(), peersByOwner: new Map() };
}

function sameToken(left: OwnerToken, right: OwnerToken): boolean {
  return left.ownerId === right.ownerId && left.leaseGeneration === right.leaseGeneration;
}

function tokenOf(descriptor: ZLinkMeshNodeDescriptor): OwnerToken {
  return { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration };
}

function hasValidDescriptorIdentity(descriptor: ZLinkMeshNodeDescriptor): boolean {
  return (
    descriptor.ownerId.length > 0 &&
    descriptor.leaseGeneration > 0n &&
    descriptor.lifecycleGeneration > 0n
  );
}

/**
 * Single owner of verified peer owner values (`OwnerId`, `LeaseGeneration`, `ExpiresAt`)
 * for connected peers (Location runtime §4.1, §9.3, Session-Actor binding §4).
 *
 * Confirmed Store time (`hasStoreTimeReached`), descriptor token changes, confirmed lease
 * loss/mismatch, and Store replacement invalidate a remembered value. Advancing a local clock
 * or failing to communicate with the Store never discards one.
 *
 * The same observation owns placement (MeshNode §5.2) and wakes callers when discovery
 * publishes descriptors.
 */
export class ZLinkRequestSourceResolver implements ZLinkPeerOwnerReadObserver {
  private state: StoreState = createStoreState(0);
  private nextSeq = 0;
  private readonly placementChanges = new Map<string, Set<() => void>>();
  private readonly monotonicNowMs: () => number;
  private readonly hasStoreTimeReached?: (storeTime: Date) => boolean;

  constructor(private readonly options: ZLinkRequestSourceResolverOptions) {
    this.monotonicNowMs = options.monotonicNowMs ?? (() => performance.now());
    this.hasStoreTimeReached = options.hasStoreTimeReached;
  }

  /** Current Store epoch. Incremented whenever `clear()` replaces Store-derived state. */
  storeEpoch(): number {
    return this.state.epoch;
  }

  /** Captures the current Store epoch and monotonic start order before a Store read. */
  beginRead(): ZLinkPeerOwnerReadOrder {
    return { epoch: this.state.epoch, sequence: ++this.nextSeq };
  }

  /**
   * Observes a complete or partial MeshNode descriptor snapshot for one mesh.
   * If a descriptor carries a different `(ownerId, leaseGeneration)` than the remembered
   * value, the previous value is dropped immediately even before the new lease is read.
   */
  observeDescriptors(
    meshName: string,
    order: ZLinkPeerOwnerReadOrder,
    descriptors: readonly ZLinkMeshNodeDescriptor[]
  ): void {
    const current = this.state;
    if (order.epoch !== current.epoch) return;
    for (const descriptor of descriptors) {
      if (descriptor.lifecycleGeneration <= 0n) continue;
      const ridHex = encodeRoutingIdStorageHex(descriptor.rid);
      const entry = this.getOrCreateEntry(
        current,
        meshName,
        ridHex,
        descriptor.lifecycleGeneration
      );
      this.applyDescriptor(current, entry, order.sequence, descriptor);
    }
  }

  /**
   * Applies an exact owner lease read result to every peer indexed under `ownerId`.
   * Missing leases, mismatched tokens, and expired leases drop remembered values immediately.
   * Live matching leases extend `ExpiresAt` without waiting for a message from the peer.
   */
  onOwnerLeaseRead(
    ownerId: string,
    order: ZLinkPeerOwnerReadOrder,
    result: ZLinkOwnerLeaseReadResult
  ): void {
    const current = this.state;
    if (order.epoch !== current.epoch) return;
    const entries = current.peersByOwner.get(ownerId);
    if (entries === undefined) return;
    for (const entry of [...entries]) {
      if (entry.removed || order.sequence < entry.appliedLeaseSeq) continue;
      this.applyLeaseResult(entry, order.sequence, ownerId, result);
    }
  }

  /** Reads and publishes the live descriptors for both scheduled discovery and placement. */
  async refreshLiveDescriptors(
    meshName: string,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    signal?.throwIfAborted();
    if (this.options.readOwnerLease !== undefined) {
      return await this.refreshWithExactLeases(meshName, signal);
    }
    const order = this.beginRead();
    const descriptors = await awaitWithAbort(this.scanDescriptors(meshName, signal), signal);
    await this.publishLegacyLiveDescriptors(meshName, descriptors, signal, order);
    return descriptors;
  }

  /** Replaces the polled descriptors of one mesh with a live descriptor listing. */
  async observeLiveDescriptors(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    signal?: AbortSignal
  ): Promise<void> {
    const order = this.beginRead();
    if (this.options.readOwnerLease !== undefined) {
      await this.publishWithExactLeases(meshName, descriptors, signal, order);
      return;
    }
    await this.publishLegacyLiveDescriptors(meshName, descriptors, signal, order);
  }

  private async refreshWithExactLeases(
    meshName: string,
    signal: AbortSignal | undefined
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    const current = this.state;
    const order = this.beginRead();
    const descriptors = await awaitWithAbort(this.scanDescriptors(meshName, signal), signal);
    signal?.throwIfAborted();
    if (current !== this.state) return [];
    return await this.publishWithExactLeases(meshName, descriptors, signal, order);
  }

  private async publishWithExactLeases(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    signal: AbortSignal | undefined,
    order: ZLinkPeerOwnerReadOrder
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    const current = this.state;
    if (order.epoch !== current.epoch) return [];
    const observation = this.getOrCreateMesh(current, meshName);
    const seen = new Set<PeerEntry>();
    const ownerIds = new Set<string>();
    for (const descriptor of descriptors) {
      if (descriptor.lifecycleGeneration <= 0n) continue;
      const ridHex = encodeRoutingIdStorageHex(descriptor.rid);
      const entry = this.getOrCreateEntry(
        current,
        meshName,
        ridHex,
        descriptor.lifecycleGeneration
      );
      this.applyDescriptor(current, entry, order.sequence, descriptor);
      seen.add(entry);
      if (hasValidDescriptorIdentity(descriptor)) ownerIds.add(descriptor.ownerId);
    }

    const leaseResults = new Map<string, ZLinkOwnerLeaseReadResult>();
    const readOwnerLease = this.options.readOwnerLease!;
    await Promise.all(
      [...ownerIds].map(async (ownerId) => {
        const leaseOrder = this.beginRead();
        const result = await awaitWithAbort(readOwnerLease(ownerId, signal), signal);
        this.onOwnerLeaseRead(ownerId, leaseOrder, result);
        leaseResults.set(ownerId, result);
      })
    );
    signal?.throwIfAborted();
    if (order.epoch !== this.state.epoch) return [];
    if (order.sequence < observation.read) return [];
    observation.read = order.sequence;

    // Remove only unseen entries that have neither a usable verified owner nor an active read.
    this.pruneUnseenEntries(current, observation, seen, order.sequence);

    const live: ZLinkMeshNodeDescriptor[] = [];
    for (const descriptor of descriptors) {
      if (!hasValidDescriptorIdentity(descriptor)) continue;
      const result = leaseResults.get(descriptor.ownerId);
      if (result !== undefined && this.isLiveLeaseForDescriptor(descriptor, result)) {
        live.push(descriptor);
      }
    }
    this.notifyPlacementChange(meshName);
    return live;
  }

  private async publishLegacyLiveDescriptors(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    signal: AbortSignal | undefined,
    order: ZLinkPeerOwnerReadOrder
  ): Promise<void> {
    const current = this.state;
    const prepared: Array<{
      readonly descriptor: ZLinkMeshNodeDescriptor;
      readonly verified: VerifiedOwner;
    }> = [];
    for (const descriptor of descriptors) {
      const verified = await this.verifyLegacyDescriptor(descriptor, signal);
      if (verified !== undefined) prepared.push({ descriptor, verified });
    }
    signal?.throwIfAborted();
    if (order.epoch !== this.state.epoch) return;
    const observation = this.getOrCreateMesh(current, meshName);
    if (order.sequence < observation.read) return;
    const seen = new Set<PeerEntry>();
    for (const { descriptor, verified } of prepared) {
      const ridHex = encodeRoutingIdStorageHex(descriptor.rid);
      const entry = this.getOrCreateEntry(
        current,
        meshName,
        ridHex,
        descriptor.lifecycleGeneration
      );
      this.applyDescriptor(current, entry, order.sequence, descriptor);
      entry.verified = verified;
      entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, order.sequence);
      seen.add(entry);
    }
    this.pruneUnseenEntries(current, observation, seen, order.sequence, true);
    observation.read = order.sequence;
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
    if (!this.state.meshes.has(meshName)) await this.waitForPlacementChange(meshName, signal);
    let refreshAvailable = true;
    for (;;) {
      signal?.throwIfAborted();
      const observation = this.state.meshes.get(meshName);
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
      const serving = this.liveDescriptors(this.state.meshes.get(meshName)).filter(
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
    if (observation === undefined) return [];
    const live: ZLinkMeshNodeDescriptor[] = [];
    for (const slot of observation.entries.values()) {
      if (Array.isArray(slot)) {
        for (const entry of slot) {
          if (entry.descriptor !== undefined && this.usableVerified(entry) !== undefined) {
            live.push(entry.descriptor);
          }
        }
      } else if (slot.descriptor !== undefined && this.usableVerified(slot) !== undefined) {
        live.push(slot.descriptor);
      }
    }
    return live;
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

  /** Drops every Store-derived value on Store replacement or shutdown (§4.1, §5.1). */
  clear(): void {
    this.state = createStoreState(this.state.epoch + 1);
    for (const meshName of this.placementChanges.keys()) this.notifyPlacementChange(meshName);
  }

  /**
   * Starts non-blocking verification when peer admission completes without a remembered value
   * (§4.1). Admission never waits for the Store read.
   */
  prefetch(
    meshName: string,
    nodeRid: RoutingId,
    nodeGeneration: bigint,
    nodeRidStorageHex = encodeRoutingIdStorageHex(nodeRid)
  ): void {
    try {
      const result = this.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex);
      if (result instanceof Promise) void result.catch(() => undefined);
    } catch {
      // Prefetch is best-effort and must never interfere with peer admission.
    }
  }

  /**
   * Returns the remembered fence synchronously (no Store read, no waiting on in-flight reads),
   * `undefined` when the sender has no live descriptor, or a promise while verifying this peer.
   */
  accept(
    meshName: string,
    nodeRid: RoutingId,
    nodeGeneration: bigint,
    nodeRidStorageHex: string,
    signal?: AbortSignal
  ): ZLinkRequestSourceFence | undefined | Promise<ZLinkRequestSourceFence | undefined> {
    throwIfAborted(signal);
    const local = this.options.localOwner?.(meshName);
    if (
      local !== undefined &&
      routingIdsEqual(local.nodeRid, nodeRid) &&
      local.nodeGeneration === nodeGeneration
    ) {
      return {
        ownerId: local.ownerId,
        leaseGeneration: local.leaseGeneration,
        nodeRid,
        nodeGeneration
      };
    }

    const current = this.state;
    const existing = this.findEntry(current, meshName, nodeRidStorageHex, nodeGeneration);
    if (existing !== undefined) {
      const usable = this.usableVerified(existing);
      if (usable !== undefined) return usable.fence;
      if (existing.inFlight !== undefined) {
        return signal === undefined ? existing.inFlight : awaitWithAbort(existing.inFlight, signal);
      }
    }

    if (this.options.readOwnerLease !== undefined) {
      const entry =
        existing ?? this.getOrCreateEntry(current, meshName, nodeRidStorageHex, nodeGeneration);
      const flight = this.verifyPeerWithExactLease(current, entry, nodeRid).finally(() => {
        if (entry.inFlight === flight) entry.inFlight = undefined;
      });
      entry.inFlight = flight;
      return signal === undefined ? flight : awaitWithAbort(flight, signal);
    }

    return this.readOnceLegacy(
      current,
      meshName,
      nodeRid,
      nodeGeneration,
      nodeRidStorageHex,
      signal
    );
  }

  private async verifyPeerWithExactLease(
    current: StoreState,
    entry: PeerEntry,
    nodeRid: RoutingId
  ): Promise<ZLinkRequestSourceFence | undefined> {
    const readOwnerLease = this.options.readOwnerLease!;
    const known = entry.descriptor;
    if (known !== undefined && hasValidDescriptorIdentity(known)) {
      const leaseOrder = this.beginRead();
      const result = await readOwnerLease(known.ownerId);
      this.onOwnerLeaseRead(known.ownerId, leaseOrder, result);
      if (!this.isActiveEntry(current, entry)) return undefined;
      if (result.kind === 'found' && this.isLiveLeaseForDescriptor(known, result)) {
        const usable = this.usableVerified(entry);
        if (usable !== undefined) return usable.fence;
        return this.recordVerifiedFromLease(entry, known, result, leaseOrder.sequence);
      }
      // §4.1: if the lease carries another token, reread descriptors once to verify it.
      if (result.kind === 'found' && result.token.leaseGeneration !== known.leaseGeneration) {
        return await this.scanAndVerifyPeer(current, entry, nodeRid);
      }
      return undefined;
    }
    return await this.scanAndVerifyPeer(current, entry, nodeRid);
  }

  private async scanAndVerifyPeer(
    current: StoreState,
    entry: PeerEntry,
    nodeRid: RoutingId
  ): Promise<ZLinkRequestSourceFence | undefined> {
    const readOwnerLease = this.options.readOwnerLease!;
    const order = this.beginRead();
    const descriptors = await this.scanDescriptors(entry.meshName);
    if (!this.isActiveEntry(current, entry)) return undefined;
    const descriptor = descriptors.find(
      (value) =>
        routingIdsEqual(value.rid, nodeRid) && value.lifecycleGeneration === entry.nodeGeneration
    );
    if (descriptor === undefined) {
      return undefined;
    }
    this.applyDescriptor(current, entry, order.sequence, descriptor);
    if (!hasValidDescriptorIdentity(descriptor)) return undefined;
    const leaseOrder = this.beginRead();
    const result = await readOwnerLease(descriptor.ownerId);
    this.onOwnerLeaseRead(descriptor.ownerId, leaseOrder, result);
    if (!this.isActiveEntry(current, entry)) return undefined;
    if (result.kind !== 'found' || !this.isLiveLeaseForDescriptor(descriptor, result)) {
      return undefined;
    }
    const usable = this.usableVerified(entry);
    if (usable !== undefined) return usable.fence;
    return this.recordVerifiedFromLease(entry, descriptor, result, leaseOrder.sequence);
  }

  private async readOnceLegacy(
    current: StoreState,
    meshName: string,
    nodeRid: RoutingId,
    nodeGeneration: bigint,
    nodeRidStorageHex: string,
    signal?: AbortSignal
  ): Promise<ZLinkRequestSourceFence | undefined> {
    const order = this.beginRead();
    const observationBefore = current.meshes.get(meshName);
    const readBefore = observationBefore?.read ?? 0;
    const descriptors = await awaitWithAbort(this.scanDescriptors(meshName, signal), signal);
    const descriptor = descriptors.find(
      (value) => routingIdsEqual(value.rid, nodeRid) && value.lifecycleGeneration === nodeGeneration
    );
    const verified =
      descriptor === undefined ? undefined : await this.verifyLegacyDescriptor(descriptor, signal);
    throwIfAborted(signal);
    if (verified === undefined) return undefined;
    const observationAfter = current.meshes.get(meshName);
    if (
      current !== this.state ||
      observationAfter !== observationBefore ||
      (observationAfter?.read ?? 0) !== readBefore
    ) {
      return verified.fence;
    }
    const entry = this.getOrCreateEntry(current, meshName, nodeRidStorageHex, nodeGeneration);
    this.applyDescriptor(current, entry, order.sequence, descriptor!);
    entry.verified = verified;
    entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, order.sequence);
    return verified.fence;
  }

  private async verifyLegacyDescriptor(
    descriptor: ZLinkMeshNodeDescriptor,
    signal?: AbortSignal
  ): Promise<VerifiedOwner | undefined> {
    if (!hasValidDescriptorIdentity(descriptor)) return undefined;
    const remainingMs = await awaitWithAbort(
      this.options.remainingOwnerTokenLeaseMs!(
        { ownerId: descriptor.ownerId, leaseGeneration: descriptor.leaseGeneration },
        signal
      ),
      signal
    );
    if (remainingMs <= 0) return undefined;
    return {
      token: tokenOf(descriptor),
      fence: {
        ownerId: descriptor.ownerId,
        leaseGeneration: descriptor.leaseGeneration,
        nodeRid: descriptor.rid,
        nodeGeneration: descriptor.lifecycleGeneration
      },
      legacyDeadlineMs: this.monotonicNowMs() + remainingMs
    };
  }

  private scanDescriptors(
    meshName: string,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    const scanner = this.options.listMeshNodes ?? this.options.listLiveMeshNodes;
    if (scanner === undefined) {
      throw new TypeError(
        'ZLinkRequestSourceResolver requires listMeshNodes or listLiveMeshNodes.'
      );
    }
    return scanner(meshName, signal);
  }

  private isActiveEntry(current: StoreState, entry: PeerEntry): boolean {
    return current === this.state && !entry.removed;
  }

  private isLiveLeaseForDescriptor(
    descriptor: ZLinkMeshNodeDescriptor,
    result: ZLinkOwnerLeaseReadResult
  ): boolean {
    return (
      result.kind === 'found' &&
      result.token.ownerId === descriptor.ownerId &&
      result.token.leaseGeneration === descriptor.leaseGeneration &&
      result.leaseExpiresAt.getTime() > result.storeNow.getTime() &&
      this.hasStoreTimeReached?.(result.leaseExpiresAt) !== true
    );
  }

  private applyDescriptor(
    current: StoreState,
    entry: PeerEntry,
    sequence: number,
    descriptor: ZLinkMeshNodeDescriptor
  ): void {
    if (entry.removed || sequence < entry.appliedDescriptorSeq) return;
    const previousOwnerId = entry.descriptor?.ownerId;
    const nextToken = tokenOf(descriptor);
    const verified = entry.verified;
    if (verified !== undefined && !sameToken(verified.token, nextToken)) {
      // §4.1: drop the previous verified owner immediately when the descriptor token changes.
      entry.verified = undefined;
    }
    entry.descriptor = descriptor;
    entry.appliedDescriptorSeq = sequence;
    if (previousOwnerId !== undefined && previousOwnerId !== descriptor.ownerId) {
      this.unindexOwner(current, previousOwnerId, entry);
    }
    if (descriptor.ownerId.length > 0) {
      this.indexOwner(current, descriptor.ownerId, entry);
    }
  }

  private applyLeaseResult(
    entry: PeerEntry,
    sequence: number,
    ownerId: string,
    result: ZLinkOwnerLeaseReadResult
  ): void {
    const verified = entry.verified;
    if (result.kind === 'missing') {
      if (verified?.token.ownerId === ownerId) {
        entry.verified = undefined;
      }
      entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, sequence);
      return;
    }
    const foundToken: OwnerToken = result.token;
    const expired =
      result.leaseExpiresAt.getTime() <= result.storeNow.getTime() ||
      this.hasStoreTimeReached?.(result.leaseExpiresAt) === true;

    if (verified !== undefined && verified.token.ownerId === ownerId) {
      if (verified.token.leaseGeneration !== foundToken.leaseGeneration || expired) {
        entry.verified = undefined;
        entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, sequence);
        return;
      }
      if (
        verified.storeExpiresAt === undefined ||
        result.leaseExpiresAt.getTime() > verified.storeExpiresAt.getTime()
      ) {
        entry.verified = { ...verified, storeExpiresAt: result.leaseExpiresAt };
      }
      entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, sequence);
      return;
    }

    const descriptor = entry.descriptor;
    if (
      descriptor !== undefined &&
      descriptor.ownerId === ownerId &&
      descriptor.leaseGeneration === foundToken.leaseGeneration &&
      !expired &&
      sequence >= entry.appliedDescriptorSeq
    ) {
      entry.verified = {
        token: foundToken,
        fence: {
          ownerId: descriptor.ownerId,
          leaseGeneration: descriptor.leaseGeneration,
          nodeRid: descriptor.rid,
          nodeGeneration: descriptor.lifecycleGeneration
        },
        storeExpiresAt: result.leaseExpiresAt
      };
      entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, sequence);
    } else if (expired || descriptor?.leaseGeneration !== foundToken.leaseGeneration) {
      entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, sequence);
    }
  }

  private recordVerifiedFromLease(
    entry: PeerEntry,
    descriptor: ZLinkMeshNodeDescriptor,
    result: Extract<ZLinkOwnerLeaseReadResult, { kind: 'found' }>,
    sequence: number
  ): ZLinkRequestSourceFence | undefined {
    if (sequence < entry.appliedDescriptorSeq) return undefined;
    const verified: VerifiedOwner = {
      token: tokenOf(descriptor),
      fence: {
        ownerId: descriptor.ownerId,
        leaseGeneration: descriptor.leaseGeneration,
        nodeRid: descriptor.rid,
        nodeGeneration: descriptor.lifecycleGeneration
      },
      storeExpiresAt: result.leaseExpiresAt
    };
    entry.verified = verified;
    entry.appliedLeaseSeq = Math.max(entry.appliedLeaseSeq, sequence);
    return verified.fence;
  }

  private usableVerified(entry: PeerEntry): VerifiedOwner | undefined {
    const verified = entry.verified;
    if (verified === undefined) return undefined;
    if (verified.storeExpiresAt !== undefined) {
      if (this.hasStoreTimeReached?.(verified.storeExpiresAt) === true) {
        entry.verified = undefined;
        return undefined;
      }
      return verified;
    }
    if (
      this.hasStoreTimeReached === undefined &&
      verified.legacyDeadlineMs !== undefined &&
      this.monotonicNowMs() >= verified.legacyDeadlineMs
    ) {
      entry.verified = undefined;
      return undefined;
    }
    return verified;
  }

  private pruneUnseenEntries(
    current: StoreState,
    observation: MeshObservation,
    seen: ReadonlySet<PeerEntry>,
    sequence: number,
    removeRegardlessOfVerified = false
  ): void {
    for (const [ridHex, slot] of [...observation.entries]) {
      if (Array.isArray(slot)) {
        const kept = slot.filter((entry) => {
          if (seen.has(entry)) return true;
          if (!this.canPrune(entry, sequence, removeRegardlessOfVerified)) return true;
          this.removeEntry(current, entry);
          return false;
        });
        if (kept.length === 0) observation.entries.delete(ridHex);
        else if (kept.length === 1) observation.entries.set(ridHex, kept[0]!);
        else observation.entries.set(ridHex, kept);
      } else if (!seen.has(slot) && this.canPrune(slot, sequence, removeRegardlessOfVerified)) {
        this.removeEntry(current, slot);
        observation.entries.delete(ridHex);
      }
    }
  }

  private canPrune(
    entry: PeerEntry,
    sequence: number,
    removeRegardlessOfVerified: boolean
  ): boolean {
    if (entry.appliedDescriptorSeq > sequence || entry.appliedLeaseSeq > sequence) return false;
    if (entry.inFlight !== undefined) return false;
    return removeRegardlessOfVerified || this.usableVerified(entry) === undefined;
  }

  private removeEntry(current: StoreState, entry: PeerEntry): void {
    entry.removed = true;
    if (entry.descriptor !== undefined) {
      this.unindexOwner(current, entry.descriptor.ownerId, entry);
    }
  }

  private getOrCreateMesh(current: StoreState, meshName: string): MeshObservation {
    let observation = current.meshes.get(meshName);
    if (observation === undefined) {
      observation = { read: 0, entries: new Map() };
      current.meshes.set(meshName, observation);
    }
    return observation;
  }

  private findEntry(
    current: StoreState,
    meshName: string,
    ridHex: string,
    nodeGeneration: bigint
  ): PeerEntry | undefined {
    const slot = current.meshes.get(meshName)?.entries.get(ridHex);
    if (slot === undefined) return undefined;
    if (!Array.isArray(slot)) {
      return slot.nodeGeneration === nodeGeneration ? slot : undefined;
    }
    for (let i = 0; i < slot.length; i++) {
      const entry = slot[i]!;
      if (entry.nodeGeneration === nodeGeneration) return entry;
    }
    return undefined;
  }

  private getOrCreateEntry(
    current: StoreState,
    meshName: string,
    ridHex: string,
    nodeGeneration: bigint
  ): PeerEntry {
    const observation = this.getOrCreateMesh(current, meshName);
    const slot = observation.entries.get(ridHex);
    if (slot === undefined) {
      const entry = createPeerEntry(meshName, ridHex, nodeGeneration);
      observation.entries.set(ridHex, entry);
      return entry;
    }
    if (!Array.isArray(slot)) {
      if (slot.nodeGeneration === nodeGeneration) return slot;
      const entry = createPeerEntry(meshName, ridHex, nodeGeneration);
      observation.entries.set(ridHex, [slot, entry]);
      return entry;
    }
    for (let i = 0; i < slot.length; i++) {
      const existing = slot[i]!;
      if (existing.nodeGeneration === nodeGeneration) return existing;
    }
    const entry = createPeerEntry(meshName, ridHex, nodeGeneration);
    slot.push(entry);
    return entry;
  }

  private indexOwner(current: StoreState, ownerId: string, entry: PeerEntry): void {
    let entries = current.peersByOwner.get(ownerId);
    if (entries === undefined) {
      entries = new Set();
      current.peersByOwner.set(ownerId, entries);
    }
    entries.add(entry);
  }

  private unindexOwner(current: StoreState, ownerId: string, entry: PeerEntry): void {
    const entries = current.peersByOwner.get(ownerId);
    if (entries === undefined) return;
    entries.delete(entry);
    if (entries.size === 0) current.peersByOwner.delete(ownerId);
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
}

function createPeerEntry(meshName: string, ridHex: string, nodeGeneration: bigint): PeerEntry {
  return {
    meshName,
    ridHex,
    nodeGeneration,
    appliedDescriptorSeq: 0,
    appliedLeaseSeq: 0,
    removed: false
  };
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
