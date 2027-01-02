import { randomBytes } from 'node:crypto';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import { ZLinkFrameworkRuntimeState } from '../../contracts';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import type { RoutingId } from '../../contracts/Common';
import type { ZLinkMeshNodeDescriptor } from '../../contracts/Locations/Rows';
import type {
  ZLinkOwnerLeaseReadResult,
  ZLinkPlacementAllocation
} from './internal-location-contracts';
import type { ZLinkPeerOwnerReadObserver, ZLinkPeerOwnerReadOrder } from './domain-store-contract';
import type { ZLinkPlacementExclusions } from './placement-exclusions';
import { encodeRoutingIdStorageHex, routingIdsEqual } from '../routing-id';
import { awaitWithAbort, createAbortError, throwIfAborted } from '../abort';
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
  readonly listMeshNodes: (
    meshName: string,
    signal?: AbortSignal
  ) => Promise<readonly ZLinkMeshNodeDescriptor[]>;
  /** Exact owner lease read returning expiresAt and storeNow together (§4.1). */
  readonly readOwnerLease: (
    ownerId: string,
    signal?: AbortSignal
  ) => Promise<ZLinkOwnerLeaseReadResult>;
  /** Confirmed Store time check from §5.1. Never inferred from a local clock. */
  readonly hasStoreTimeReached?: (storeTime: Date) => boolean;
  /** Returns this host's current owner values without reading the Store (§4.1). */
  readonly localOwner?: (meshName: string) => ZLinkRequestSourceFence | undefined;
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
  readonly storeExpiresAt: Date;
  readonly gracefulRelease?: boolean;
}

interface InFlightOperation<T> {
  promise: Promise<T>;
  readonly controller: AbortController;
  waiters: number;
  settled?: boolean;
  abortedByWaiters?: boolean;
  error?: unknown;
}

type InFlightVerification = InFlightOperation<ZLinkRequestSourceFence | undefined>;
type InFlightPublication = InFlightOperation<readonly ZLinkMeshNodeDescriptor[]>;

interface PeerEntry {
  readonly meshName: string;
  readonly ridHex: string;
  readonly nodeGeneration: bigint;
  descriptor?: ZLinkMeshNodeDescriptor;
  appliedDescriptorSeq: number;
  /** Start order of the descriptor read that first set or changed `(ownerId, leaseGeneration)`. */
  tokenChangedSeq: number;
  verified?: VerifiedOwner;
  appliedLeaseSeq: number;
  inFlight?: InFlightVerification;
  removed: boolean;
}

interface LiveDescriptorSnapshot {
  readonly entry: PeerEntry;
  readonly token: OwnerToken;
  readonly descriptor: ZLinkMeshNodeDescriptor;
}

interface MeshObservation {
  /** Start order of the Store read that listed the whole mesh; 0 when none did. */
  read: number;
  /** Latest full-mesh publication matching `read` so superseded selectors wait for its outcome. */
  latestPublication?: InFlightPublication;
  /** Source-verification entries kept per §4.1/§5 even if a descriptor disappears from a scan. */
  readonly entries: Map<string, PeerEntry | PeerEntry[]>;
  /**
   * Entries confirmed present by the latest complete mesh scan (placement candidates only).
   * Each entry keeps the descriptor snapshot from the publication that verified it so a later
   * failed publication cannot expose unverified capacity changes on the same token.
   */
  liveEntries: readonly LiveDescriptorSnapshot[];
}

interface StoreState {
  readonly epoch: number;
  readonly controller: AbortController;
  readonly meshes: Map<string, MeshObservation>;
  readonly peersByOwner: Map<string, Set<PeerEntry>>;
}

const SUPERSEDED_BY_ABORT = Symbol('superseded-by-abort');

function createStoreState(epoch: number): StoreState {
  return { epoch, controller: new AbortController(), meshes: new Map(), peersByOwner: new Map() };
}

function combineSignals(
  epochSignal: AbortSignal,
  externalSignal: AbortSignal | undefined
): AbortSignal {
  return externalSignal === undefined
    ? epochSignal
    : AbortSignal.any([epochSignal, externalSignal]);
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
  private disposed = false;
  private readonly placementChanges = new Map<string, Set<() => void>>();
  private readonly targetCandidateChanges = new Map<string, Set<() => void>>();
  private readonly routeRetentionByMesh = new Map<
    string,
    (nodeRidHex: string, nodeGeneration: bigint) => boolean
  >();

  bindRouteRetention(
    meshName: string,
    retainsRoute: (nodeRidHex: string, nodeGeneration: bigint) => boolean
  ): () => void {
    this.routeRetentionByMesh.set(meshName, retainsRoute);
    return () => {
      if (this.routeRetentionByMesh.get(meshName) === retainsRoute) {
        this.routeRetentionByMesh.delete(meshName);
      }
    };
  }

  isDescriptorMissingFromScan(
    meshName: string,
    nodeRidHex: string,
    nodeGeneration: bigint
  ): boolean {
    const observation = this.state.meshes.get(meshName);
    if (observation === undefined || observation.read === 0) return false;
    const entry = this.findEntry(this.state, meshName, nodeRidHex, nodeGeneration);
    return entry !== undefined && !entry.removed && entry.appliedDescriptorSeq < observation.read;
  }

  onEndedAdmissionRemoved(meshName: string, nodeRidHex: string, nodeGeneration: bigint): void {
    const entry = this.findEntry(this.state, meshName, nodeRidHex, nodeGeneration);
    if (entry !== undefined && !entry.removed && entry.verified?.gracefulRelease === true) {
      entry.verified = undefined;
    }
  }
  private readonly hasStoreTimeReached?: (storeTime: Date) => boolean;

  constructor(private readonly options: ZLinkRequestSourceResolverOptions) {
    this.hasStoreTimeReached = options.hasStoreTimeReached;
  }

  /** Current Store epoch. Incremented whenever `clear()` replaces Store-derived state. */
  storeEpoch(): number {
    return this.state.epoch;
  }

  /** Whether a RouteMesh target remains eligible under the latest Location observation. */
  isTargetCandidateEligible(
    meshName: string,
    nodeRoutingId: string,
    nodeGeneration: bigint,
    deferMissingDescriptor = false
  ): boolean {
    const observation = this.state.meshes.get(meshName);
    if (observation === undefined) return true;
    const entry = this.findEntry(
      this.state,
      meshName,
      encodeRoutingIdStorageHex(nodeRoutingId as RoutingId),
      nodeGeneration
    );
    if (entry === undefined) return true;
    return this.isEntryEligible(entry, observation.read, deferMissingDescriptor);
  }

  private isEntryEligible(entry: PeerEntry, read: number, deferMissingDescriptor = false): boolean {
    const confirmedLeaseInvalid =
      entry.appliedLeaseSeq > 0 &&
      entry.appliedLeaseSeq >= entry.tokenChangedSeq &&
      !this.hasUsableVerified(entry);
    if (confirmedLeaseInvalid) return false;
    if (entry.appliedDescriptorSeq < read) return deferMissingDescriptor;
    // New peers and Store failures remain candidates until an exact read confirms
    // Missing, a token mismatch, or expiry.
    return true;
  }

  /** Drops a remembered invalid target after its admitted MeshNode route has ended. */
  forgetTargetCandidate(
    meshName: string,
    nodeRid: RoutingId | undefined,
    nodeGeneration: bigint,
    endpoint: string | undefined
  ): void {
    if (nodeRid === undefined || endpoint === undefined) return;
    const current = this.state;
    const observation = current.meshes.get(meshName);
    if (observation === undefined) return;
    const ridHex = encodeRoutingIdStorageHex(nodeRid);
    const slot = observation.entries.get(ridHex);
    if (slot === undefined) return;
    const entries = Array.isArray(slot) ? slot : [slot];
    const excludedFromTargets = new Set<PeerEntry>();
    let removed = false;
    for (const entry of entries) {
      // A late close for the old address must not unindex a replacement with the same RID.
      if (
        entry.nodeGeneration !== nodeGeneration ||
        entry.descriptor === undefined ||
        normalizeEndpoint(entry.descriptor.endpoint) !== normalizeEndpoint(endpoint)
      )
        continue;
      excludedFromTargets.add(entry);
      if (this.hasRetainedRouteForGracefulRelease(entry)) {
        // Keep the entry and its remembered owner while an ended admission is still draining
        // queued inbound records (§4.1); exclude it from new target selection immediately.
        continue;
      }
      this.removeEntry(current, entry);
      removed = true;
    }
    if (excludedFromTargets.size === 0) return;
    if (removed) {
      const kept = entries.filter((entry) => !entry.removed);
      if (kept.length === 0) observation.entries.delete(ridHex);
      else observation.entries.set(ridHex, kept.length === 1 ? kept[0]! : kept);
    }
    observation.liveEntries = observation.liveEntries.filter(
      (live) => !live.entry.removed && !excludedFromTargets.has(live.entry)
    );
    this.notifyTargetCandidateChange(meshName);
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
    const changedMeshes = new Set<string>();
    for (const entry of [...entries]) {
      if (entry.removed || order.sequence <= entry.appliedLeaseSeq) continue;
      const observation = current.meshes.get(entry.meshName);
      const wasEligible =
        observation === undefined || this.isEntryEligible(entry, observation.read);
      this.applyLeaseResult(entry, order.sequence, ownerId, result);
      const isEligible = observation === undefined || this.isEntryEligible(entry, observation.read);
      if (wasEligible !== isEligible && observation?.latestPublication?.settled !== false) {
        changedMeshes.add(entry.meshName);
      }
    }
    for (const meshName of changedMeshes) this.notifyTargetCandidateChange(meshName);
  }

  /** Rebuild synchronous RouteMesh selection plans when owner evidence changes. */
  onPlacementChanged(meshName: string, listener: () => void): () => void {
    let listeners = this.targetCandidateChanges.get(meshName);
    if (listeners === undefined) {
      listeners = new Set();
      this.targetCandidateChanges.set(meshName, listeners);
    }
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
      if (listeners.size === 0) this.targetCandidateChanges.delete(meshName);
    };
  }

  /** Reads and publishes the live descriptors for both scheduled discovery and placement. */
  async refreshLiveDescriptors(
    meshName: string,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    for (;;) {
      signal?.throwIfAborted();
      const current = this.state;
      if (this.disposed) return [];
      const order = this.beginRead();
      const combined = combineSignals(current.controller.signal, signal);
      let descriptors: readonly ZLinkMeshNodeDescriptor[];
      try {
        descriptors = await awaitWithAbort(this.scanDescriptors(meshName, combined), combined);
      } catch (error) {
        if (current.controller.signal.aborted && signal?.aborted !== true) return [];
        throw error;
      }
      signal?.throwIfAborted();
      if (current !== this.state) return [];
      const published = await this.publishWithExactLeases(
        meshName,
        descriptors,
        current,
        signal,
        order
      );
      if (published !== SUPERSEDED_BY_ABORT) return published;
    }
  }

  /** Replaces the polled descriptors of one mesh with a live descriptor listing. */
  async observeLiveDescriptors(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    signal?: AbortSignal
  ): Promise<void> {
    const current = this.state;
    const order = this.beginRead();
    await this.publishWithExactLeases(meshName, descriptors, current, signal, order);
  }

  private async publishWithExactLeases(
    meshName: string,
    descriptors: readonly ZLinkMeshNodeDescriptor[],
    current: StoreState,
    signal: AbortSignal | undefined,
    order: ZLinkPeerOwnerReadOrder
  ): Promise<readonly ZLinkMeshNodeDescriptor[] | typeof SUPERSEDED_BY_ABORT> {
    signal?.throwIfAborted();
    if (order.epoch !== this.state.epoch || current !== this.state) return [];
    const observation = this.getOrCreateMesh(current, meshName);
    if (order.sequence <= observation.read) {
      return await this.awaitLatestPublication(observation, current, signal);
    }
    observation.read = order.sequence;

    const seen = new Set<PeerEntry>();
    const ownerIds = new Set<string>();
    const snapshots = new Map<PeerEntry, ZLinkMeshNodeDescriptor>();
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
      snapshots.set(entry, descriptor);
      if (hasValidDescriptorIdentity(descriptor)) ownerIds.add(descriptor.ownerId);
    }

    // Complete scan succeeded: drop candidates absent from this list (and replaced tokens)
    // immediately from placement while keeping source-verification entries per §4.1/§5.
    // Retain existing verified snapshots so unverified capacity changes are not exposed before
    // the exact lease read completes.
    const retained: LiveDescriptorSnapshot[] = [];
    for (const live of observation.liveEntries) {
      if (!seen.has(live.entry) || live.entry.removed) continue;
      const nextDescriptor = snapshots.get(live.entry);
      if (
        nextDescriptor !== undefined &&
        hasValidDescriptorIdentity(nextDescriptor) &&
        sameToken(live.token, tokenOf(nextDescriptor)) &&
        this.usableVerifiedForTarget(live.entry) !== undefined
      ) {
        retained.push(live);
      }
    }
    if (retained.length !== observation.liveEntries.length) {
      // Drop absent/replaced candidates immediately without waking waiting selectors before
      // the replacement candidates finish exact lease verification (avoids spurious rescans).
      observation.liveEntries = retained;
    }
    this.notifyTargetCandidateChange(meshName);

    const controller = new AbortController();
    const combined = combineSignals(current.controller.signal, controller.signal);
    const orderedOwners = [...ownerIds];
    const publication: InFlightPublication = {
      promise: Promise.resolve([]),
      controller,
      waiters: 0,
      settled: false,
      abortedByWaiters: false
    };
    const run = async (): Promise<readonly ZLinkMeshNodeDescriptor[]> => {
      try {
        const leaseResults = await Promise.allSettled(
          orderedOwners.map(async (ownerId) => {
            await this.readExactOwnerLease(ownerId, current, combined);
          })
        );
        if (current !== this.state || order.epoch !== this.state.epoch) {
          publication.settled = true;
          return [];
        }
        if (controller.signal.aborted) {
          controller.signal.throwIfAborted();
        }

        const verifiedOwners = new Set<string>();
        let firstRejected: PromiseRejectedResult | undefined;
        for (let i = 0; i < leaseResults.length; i++) {
          const result = leaseResults[i]!;
          if (result.status === 'fulfilled') {
            verifiedOwners.add(orderedOwners[i]!);
          } else {
            firstRejected ??= result;
          }
        }
        if (order.sequence < observation.read) {
          if (firstRejected !== undefined) {
            throw firstRejected.reason;
          }
          publication.settled = true;
          return [];
        }

        // Keep unseen entries that still have a usable remembered owner (for source verification)
        // or an active read, while keeping them excluded from `observation.liveEntries` (placement).
        this.pruneUnseenEntries(current, observation, seen, order.sequence);

        const previousByEntry = new Map<PeerEntry, LiveDescriptorSnapshot>();
        for (const previous of observation.liveEntries) {
          previousByEntry.set(previous.entry, previous);
        }

        const liveEntries: LiveDescriptorSnapshot[] = [];
        const live: ZLinkMeshNodeDescriptor[] = [];
        for (const entry of seen) {
          if (entry.removed) continue;
          const published = snapshots.get(entry);
          const currentDescriptor = entry.descriptor;
          const usable = this.usableVerifiedForTarget(entry);
          if (
            published === undefined ||
            currentDescriptor === undefined ||
            !hasValidDescriptorIdentity(currentDescriptor) ||
            usable === undefined ||
            !sameToken(usable.token, tokenOf(currentDescriptor)) ||
            !sameToken(usable.token, tokenOf(published))
          ) {
            continue;
          }
          if (verifiedOwners.has(published.ownerId)) {
            liveEntries.push({
              entry,
              token: usable.token,
              descriptor: published
            });
            live.push(published);
          } else {
            const previous = previousByEntry.get(entry);
            if (previous !== undefined && sameToken(previous.token, usable.token)) {
              liveEntries.push(previous);
            }
          }
        }
        observation.liveEntries = liveEntries;
        this.notifyTargetCandidateChange(meshName);
        publication.error = firstRejected?.reason;
        publication.settled = true;
        this.notifyPlacementChange(meshName);
        if (firstRejected !== undefined) {
          throw firstRejected.reason;
        }
        return live;
      } catch (error) {
        publication.settled = true;
        if (publication.abortedByWaiters !== true) {
          publication.error = error;
        }
        throw error;
      }
    };
    publication.promise = run();
    observation.latestPublication = publication;
    const result = await this.awaitInFlight(publication, signal);
    if (current !== this.state || order.epoch !== this.state.epoch) return [];
    if (order.sequence < observation.read) {
      return await this.awaitLatestPublication(observation, current, signal);
    }
    return result;
  }

  private async awaitLatestPublication(
    observation: MeshObservation,
    current: StoreState,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[] | typeof SUPERSEDED_BY_ABORT> {
    for (;;) {
      signal?.throwIfAborted();
      if (current !== this.state) return [];
      const latest = observation.latestPublication;
      if (latest === undefined) {
        return this.liveDescriptors(observation);
      }
      if (latest.abortedByWaiters === true) {
        return SUPERSEDED_BY_ABORT;
      }
      if (latest.settled === true && latest.error === undefined) {
        return this.liveDescriptors(observation);
      }
      await this.awaitInFlight(latest, signal);
      if (current !== this.state) return [];
      if (observation.latestPublication === latest) {
        return this.liveDescriptors(observation);
      }
    }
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
    let refreshAvailable = true;
    for (;;) {
      signal?.throwIfAborted();
      if (this.disposed) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
          'Placement ended because the host is stopping.'
        );
      }
      const current = this.state;
      const observation = current.meshes.get(meshName);
      if (observation === undefined) {
        // Store replacement clears `state.meshes` without closing the host (§5.1). Wait for the
        // first scan on the replacement Store instead of failing with ShuttingDown.
        refreshAvailable = true;
        await this.waitForPlacementChange(meshName, signal);
        continue;
      }
      const candidates = this.placementCandidates(
        this.liveDescriptors(observation),
        kind,
        stableType,
        excluded
      );
      if (candidates.length === 0) {
        if (!refreshAvailable || (excluded !== undefined && !excluded.consumeRefresh())) {
          return undefined;
        }
        await this.refreshLiveDescriptors(meshName, signal);
        refreshAvailable = excluded === undefined && current !== this.state;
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
    ended?: ZLinkPlacementAllocation,
    excluded?: ZLinkPlacementExclusions
  ): Promise<InstancePlacement> {
    let refreshAvailable = true;
    for (;;) {
      signal?.throwIfAborted();
      if (this.disposed) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
          'Placement ended because the host is stopping.'
        );
      }
      const current = this.state;
      const serving = this.liveDescriptors(current.meshes.get(meshName)).filter(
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
          excluded,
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
      await this.refreshLiveDescriptors(meshName, signal);
      refreshAvailable = current !== this.state;
    }
  }

  private liveDescriptors(observation: MeshObservation | undefined): ZLinkMeshNodeDescriptor[] {
    if (observation === undefined) return [];
    const live: ZLinkMeshNodeDescriptor[] = [];
    for (const snapshot of observation.liveEntries) {
      if (snapshot.entry.removed) continue;
      const usable = this.usableVerifiedForTarget(snapshot.entry);
      if (
        hasValidDescriptorIdentity(snapshot.descriptor) &&
        usable !== undefined &&
        sameToken(usable.token, snapshot.token)
      ) {
        live.push(snapshot.descriptor);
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

  /** Drops every Store-derived value on Store replacement without shutting down (§4.1, §5.1). */
  clear(): void {
    const previous = this.state;
    this.state = createStoreState(previous.epoch + 1);
    previous.controller.abort(createAbortError());
    for (const meshName of this.placementChanges.keys()) this.notifyPlacementChange(meshName);
    for (const meshName of this.targetCandidateChanges.keys()) {
      this.notifyTargetCandidateChange(meshName);
    }
  }

  /** Permanently closes placement waits during host shutdown. */
  dispose(): void {
    this.disposed = true;
    this.clear();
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
      const usable = this.usableVerifiedForInboundSource(existing);
      if (usable !== undefined) return usable.fence;
      if (existing.inFlight !== undefined && !existing.inFlight.controller.signal.aborted) {
        return this.awaitInFlight(existing.inFlight, signal);
      }
    }

    const entry =
      existing ?? this.getOrCreateEntry(current, meshName, nodeRidStorageHex, nodeGeneration);
    const controller = new AbortController();
    const combined = combineSignals(current.controller.signal, controller.signal);
    const promise = this.verifyPeerWithExactLease(current, entry, nodeRid, combined).finally(() => {
      if (entry.inFlight?.promise === promise) entry.inFlight = undefined;
    });
    const inFlight: InFlightVerification = { promise, controller, waiters: 0 };
    entry.inFlight = inFlight;
    return this.awaitInFlight(inFlight, signal);
  }

  private awaitInFlight<T>(inFlight: InFlightOperation<T>, signal?: AbortSignal): Promise<T> {
    if (signal === undefined) {
      inFlight.waiters += 1;
      return inFlight.promise;
    }
    signal.throwIfAborted();
    inFlight.waiters += 1;
    return new Promise((resolve, reject) => {
      let settled = false;
      const cleanup = () => {
        signal.removeEventListener('abort', onAbort);
      };
      const onAbort = () => {
        if (settled) return;
        settled = true;
        cleanup();
        inFlight.waiters -= 1;
        if (inFlight.waiters === 0) {
          if (inFlight.settled !== true) inFlight.abortedByWaiters = true;
          inFlight.controller.abort(signal.reason);
        }
        reject(signal.reason);
      };
      signal.addEventListener('abort', onAbort, { once: true });
      inFlight.promise.then(
        (value) => {
          if (settled) return;
          settled = true;
          cleanup();
          resolve(value);
        },
        (error) => {
          if (settled) return;
          settled = true;
          cleanup();
          reject(error);
        }
      );
    });
  }

  private async readExactOwnerLease(
    ownerId: string,
    current: StoreState,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReadResult> {
    const leaseOrder = this.beginRead();
    const result = await awaitWithAbort(this.options.readOwnerLease(ownerId, signal), signal);
    if (current === this.state) {
      this.onOwnerLeaseRead(ownerId, leaseOrder, result);
    }
    return result;
  }

  private async verifyPeerWithExactLease(
    current: StoreState,
    entry: PeerEntry,
    nodeRid: RoutingId,
    signal: AbortSignal
  ): Promise<ZLinkRequestSourceFence | undefined> {
    try {
      const known = entry.descriptor;
      if (known !== undefined && hasValidDescriptorIdentity(known)) {
        const result = await this.readExactOwnerLease(known.ownerId, current, signal);
        if (!this.isActiveEntry(current, entry)) return undefined;
        const usable = this.usableVerifiedForInboundSource(entry);
        if (usable !== undefined) return usable.fence;
        // §4.1: if the lease carries another token, reread descriptors once to verify it.
        if (result.kind === 'found' && result.token.leaseGeneration !== known.leaseGeneration) {
          return await this.scanAndVerifyPeer(current, entry, nodeRid, signal);
        }
        return undefined;
      }
      return await this.scanAndVerifyPeer(current, entry, nodeRid, signal);
    } catch (error) {
      if (current.controller.signal.aborted) return undefined;
      throw error;
    }
  }

  private async scanAndVerifyPeer(
    current: StoreState,
    entry: PeerEntry,
    nodeRid: RoutingId,
    signal: AbortSignal
  ): Promise<ZLinkRequestSourceFence | undefined> {
    const order = this.beginRead();
    const descriptors = await awaitWithAbort(this.scanDescriptors(entry.meshName, signal), signal);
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
    await this.readExactOwnerLease(descriptor.ownerId, current, signal);
    if (!this.isActiveEntry(current, entry)) return undefined;
    return this.usableVerifiedForInboundSource(entry)?.fence;
  }

  private scanDescriptors(
    meshName: string,
    signal?: AbortSignal
  ): Promise<readonly ZLinkMeshNodeDescriptor[]> {
    return this.options.listMeshNodes(meshName, signal);
  }

  private isActiveEntry(current: StoreState, entry: PeerEntry): boolean {
    return current === this.state && !entry.removed;
  }

  private applyDescriptor(
    current: StoreState,
    entry: PeerEntry,
    sequence: number,
    descriptor: ZLinkMeshNodeDescriptor
  ): void {
    if (entry.removed || sequence < entry.appliedDescriptorSeq) return;
    const previousDescriptor = entry.descriptor;
    const previousOwnerId = previousDescriptor?.ownerId;
    const nextToken = tokenOf(descriptor);
    const tokenChanged =
      previousDescriptor === undefined || !sameToken(tokenOf(previousDescriptor), nextToken);
    if (tokenChanged) {
      entry.tokenChangedSeq = sequence;
    }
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
        if (
          result.storeNow !== undefined &&
          result.storeNow.getTime() < verified.storeExpiresAt.getTime() &&
          this.hasStoreTimeReached?.(verified.storeExpiresAt) !== true &&
          this.hasRetainedRouteForGracefulRelease(entry)
        ) {
          entry.verified =
            verified.gracefulRelease === true ? verified : { ...verified, gracefulRelease: true };
        } else {
          entry.verified = undefined;
        }
      }
      entry.appliedLeaseSeq = sequence;
      return;
    }
    const foundToken: OwnerToken = result.token;
    const expired =
      result.leaseExpiresAt.getTime() <= result.storeNow.getTime() ||
      this.hasStoreTimeReached?.(result.leaseExpiresAt) === true;

    if (verified !== undefined && verified.token.ownerId === ownerId) {
      if (verified.token.leaseGeneration !== foundToken.leaseGeneration || expired) {
        entry.verified = undefined;
        entry.appliedLeaseSeq = sequence;
        return;
      }
      if (
        result.leaseExpiresAt.getTime() > verified.storeExpiresAt.getTime() ||
        verified.gracefulRelease === true
      ) {
        entry.verified = {
          ...verified,
          storeExpiresAt:
            result.leaseExpiresAt.getTime() > verified.storeExpiresAt.getTime()
              ? result.leaseExpiresAt
              : verified.storeExpiresAt,
          gracefulRelease: false
        };
      }
      entry.appliedLeaseSeq = sequence;
      return;
    }

    const descriptor = entry.descriptor;
    if (
      descriptor !== undefined &&
      descriptor.ownerId === ownerId &&
      descriptor.leaseGeneration === foundToken.leaseGeneration &&
      !expired &&
      sequence >= entry.tokenChangedSeq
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
      entry.appliedLeaseSeq = sequence;
    } else if (expired || descriptor?.leaseGeneration !== foundToken.leaseGeneration) {
      entry.appliedLeaseSeq = sequence;
    }
  }

  private hasUsableVerified(entry: PeerEntry): boolean {
    return this.usableVerifiedForTarget(entry) !== undefined;
  }

  private usableVerifiedForTarget(entry: PeerEntry): VerifiedOwner | undefined {
    const verified = entry.verified;
    if (verified === undefined) return undefined;
    if (this.hasStoreTimeReached?.(verified.storeExpiresAt) === true) {
      entry.verified = undefined;
      return undefined;
    }
    return verified.gracefulRelease === true ? undefined : verified;
  }

  private usableVerifiedForInboundSource(entry: PeerEntry): VerifiedOwner | undefined {
    const verified = entry.verified;
    if (verified === undefined) return undefined;
    if (this.hasStoreTimeReached?.(verified.storeExpiresAt) === true) {
      entry.verified = undefined;
      return undefined;
    }
    if (verified.gracefulRelease === true && !this.retainsRoute(entry)) {
      entry.verified = undefined;
      return undefined;
    }
    return verified;
  }

  private retainsRoute(entry: PeerEntry): boolean {
    const retains = this.routeRetentionByMesh.get(entry.meshName);
    return retains === undefined || retains(entry.ridHex, entry.nodeGeneration);
  }

  private hasRetainedRouteForGracefulRelease(entry: PeerEntry): boolean {
    const retains = this.routeRetentionByMesh.get(entry.meshName);
    return retains !== undefined && retains(entry.ridHex, entry.nodeGeneration);
  }

  private pruneUnseenEntries(
    current: StoreState,
    observation: MeshObservation,
    seen: ReadonlySet<PeerEntry>,
    sequence: number
  ): void {
    for (const [ridHex, slot] of [...observation.entries]) {
      if (Array.isArray(slot)) {
        const kept = slot.filter((entry) => {
          if (seen.has(entry)) return true;
          if (!this.canPrune(entry, sequence)) return true;
          this.removeEntry(current, entry);
          return false;
        });
        if (kept.length === 0) observation.entries.delete(ridHex);
        else if (kept.length === 1) observation.entries.set(ridHex, kept[0]!);
        else observation.entries.set(ridHex, kept);
      } else if (!seen.has(slot) && this.canPrune(slot, sequence)) {
        this.removeEntry(current, slot);
        observation.entries.delete(ridHex);
      }
    }
  }

  private canPrune(entry: PeerEntry, sequence: number): boolean {
    return (
      entry.descriptor === undefined &&
      entry.appliedDescriptorSeq <= sequence &&
      entry.inFlight === undefined
    );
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
      observation = { read: 0, entries: new Map(), liveEntries: [] };
      current.meshes.set(meshName, observation);
    }
    return observation;
  }

  pruneDisconnectedTargetCandidates(
    meshName: string,
    isConnected: (nodeRoutingId: string, nodeGeneration: bigint) => boolean
  ): void {
    const current = this.state;
    const observation = current.meshes.get(meshName);
    if (observation === undefined) return;
    let removedCount = 0;
    for (const [ridHex, slot] of [...observation.entries]) {
      const entries = Array.isArray(slot) ? slot : [slot];
      const kept = entries.filter((entry) => {
        const descriptor = entry.descriptor;
        if (descriptor === undefined || this.isEntryEligible(entry, observation.read)) return true;
        if (isConnected(String(descriptor.rid), entry.nodeGeneration)) return true;
        this.removeEntry(current, entry);
        removedCount++;
        return false;
      });
      if (kept.length === 0) observation.entries.delete(ridHex);
      else if (kept.length === 1) observation.entries.set(ridHex, kept[0]!);
      else if (kept.length !== entries.length) observation.entries.set(ridHex, kept);
    }
    if (removedCount === 0) return;
    observation.liveEntries = observation.liveEntries.filter((live) => !live.entry.removed);
    this.notifyTargetCandidateChange(meshName);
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

  private notifyTargetCandidateChange(meshName: string): void {
    for (const notify of this.targetCandidateChanges.get(meshName) ?? []) notify();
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
    tokenChangedSeq: 0,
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
