import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts/Errors';
import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides,
  type ZLinkResolvedLocationOptions
} from '../../contracts/Locations/Options';
import {
  type ZLinkLocationOwnerToken,
  type ZLinkOwnerLeaseReadResult
} from './internal-location-contracts';
import type { ZLinkOwnerLeaseStore } from './internal-store-contracts';
import { startOutsideStateLane, ZLinkStateLane } from '../execution/state-lane';

export interface ZLinkOwnerLeaseTrackerOptions {
  readonly store: ZLinkOwnerLeaseStore;
  readonly options?: ZLinkLocationOptionOverrides;
  readonly monotonicNowMs?: () => number;
  readonly hasStoreTimeReached?: (storeTime: Date) => boolean;
}

interface OwnerLeaseTrackerSnapshot {
  readonly result: ZLinkOwnerLeaseReadResult;
  readonly refreshAtMs: number;
  readonly deadlineMs: number;
}

interface OwnerLeaseRefresh {
  readonly promise: Promise<OwnerLeaseTrackerSnapshot>;
  readonly resolve: (snapshot: OwnerLeaseTrackerSnapshot) => void;
  readonly reject: (error: unknown) => void;
}

export class ZLinkOwnerLeaseTracker {
  private readonly lane = new ZLinkStateLane();
  private readonly store: ZLinkOwnerLeaseStore;
  private readonly options: ZLinkResolvedLocationOptions;
  private readonly monotonicNowMs: () => number;
  private readonly hasStoreTimeReached?: (storeTime: Date) => boolean;
  private readonly snapshots = new Map<string, OwnerLeaseTrackerSnapshot>();
  private readonly refreshes = new Map<string, OwnerLeaseRefresh>();
  private liveOwnerFingerprint?: string;
  private liveOwnerVersion = 0;

  constructor(options: ZLinkOwnerLeaseTrackerOptions) {
    this.store = options.store;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...options.options };
    this.monotonicNowMs = options.monotonicNowMs ?? (() => performance.now());
    this.hasStoreTimeReached = options.hasStoreTimeReached;
  }

  clear(): void {
    const pending = [...this.refreshes.values()];
    this.snapshots.clear();
    this.refreshes.clear();
    this.liveOwnerFingerprint = undefined;
    this.liveOwnerVersion++;
    for (const refresh of pending) {
      refresh.reject(
        new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Location Store was replaced while reading owner lease.'
        )
      );
    }
  }

  async isOwnerLive(ownerId: string, signal?: AbortSignal): Promise<boolean> {
    const snapshot = await this.getSnapshot(ownerId, signal);
    return this.isLive(snapshot);
  }

  async remainingLeaseMs(ownerId: string, signal?: AbortSignal): Promise<number> {
    const snapshot = await this.getSnapshot(ownerId, signal);
    return Math.max(0, snapshot.deadlineMs - this.monotonicNowMs());
  }

  async remainingOwnerTokenLeaseMs(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<number> {
    const snapshot = await this.getSnapshot(owner.ownerId, signal);
    return Math.max(0, deadlineForToken(snapshot, owner) - this.monotonicNowMs());
  }

  async ownerTokenLeaseDeadlineMs(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<number> {
    const snapshot = await this.getSnapshot(owner.ownerId, signal);
    return deadlineForToken(snapshot, owner);
  }

  async isOwnerTokenLive(owner: ZLinkLocationOwnerToken, signal?: AbortSignal): Promise<boolean> {
    const snapshot = await this.getSnapshot(owner.ownerId, signal);
    if (
      snapshot.result.kind !== 'found' ||
      snapshot.result.token.leaseGeneration !== owner.leaseGeneration
    ) {
      return false;
    }
    if (snapshot.result.leaseExpiresAt.getTime() <= snapshot.result.storeNow.getTime()) {
      return false;
    }
    if (this.hasStoreTimeReached !== undefined) {
      return !this.hasStoreTimeReached(snapshot.result.leaseExpiresAt);
    }
    return snapshot.deadlineMs > this.monotonicNowMs();
  }

  async ownerTokenLeaseExpiresAt(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<Date | undefined> {
    const snapshot = await this.getSnapshot(owner.ownerId, signal);
    return snapshot.result.kind === 'found' &&
      snapshot.result.token.leaseGeneration === owner.leaseGeneration
      ? snapshot.result.leaseExpiresAt
      : undefined;
  }

  async ownerTokenLeaseWindow(
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<{
    readonly live: boolean;
    readonly deadlineMs: number;
    readonly leaseExpiresAt: Date | undefined;
  }> {
    const snapshot = await this.getSnapshot(owner.ownerId, signal);
    const matching =
      snapshot.result.kind === 'found' &&
      snapshot.result.token.leaseGeneration === owner.leaseGeneration;
    const deadlineMs = deadlineForToken(snapshot, owner);
    const leaseExpiresAt = matching ? snapshot.result.leaseExpiresAt : undefined;
    const live =
      matching &&
      snapshot.result.leaseExpiresAt.getTime() > snapshot.result.storeNow.getTime() &&
      (this.hasStoreTimeReached !== undefined
        ? !this.hasStoreTimeReached(snapshot.result.leaseExpiresAt)
        : deadlineMs > this.monotonicNowMs());
    return { live, deadlineMs, leaseExpiresAt };
  }

  async getLiveOwnerSetVersion(signal?: AbortSignal): Promise<number> {
    const owners = await this.lane.run(() => [...this.snapshots.keys()]);
    const refreshed = await Promise.all(owners.map((ownerId) => this.getSnapshot(ownerId, signal)));
    const live = refreshed
      .filter((snapshot) => this.isLive(snapshot))
      .map((snapshot) => (snapshot.result.kind === 'found' ? snapshot.result.token.ownerId : ''))
      .filter((ownerId) => ownerId.length > 0)
      .sort()
      .join('\n');
    return await this.lane.run(() => {
      if (live !== this.liveOwnerFingerprint) {
        this.liveOwnerFingerprint = live;
        this.liveOwnerVersion++;
      }
      return this.liveOwnerVersion;
    });
  }

  private async getSnapshot(
    ownerId: string,
    signal?: AbortSignal
  ): Promise<OwnerLeaseTrackerSnapshot> {
    const prepared = await this.lane.run(() => this.prepareSnapshotRefresh(ownerId));
    if ('result' in prepared) return prepared;
    if (prepared.start) {
      void startOutsideStateLane(() => this.refreshSnapshot(ownerId, signal, prepared.refresh));
    }
    return await prepared.refresh.promise;
  }

  private prepareSnapshotRefresh(
    ownerId: string
  ): OwnerLeaseTrackerSnapshot | { readonly refresh: OwnerLeaseRefresh; readonly start: boolean } {
    const current = this.snapshots.get(ownerId);
    if (current !== undefined && this.monotonicNowMs() < current.refreshAtMs) return current;
    const activeRefresh = this.refreshes.get(ownerId);
    if (activeRefresh !== undefined) return { refresh: activeRefresh, start: false };

    let resolve!: (snapshot: OwnerLeaseTrackerSnapshot) => void;
    let reject!: (error: unknown) => void;
    const promise = new Promise<OwnerLeaseTrackerSnapshot>((complete, fail) => {
      resolve = complete;
      reject = fail;
    });
    promise.catch(() => {});
    const refresh = { promise, resolve, reject };
    this.refreshes.set(ownerId, refresh);
    return { refresh, start: true };
  }

  private async refreshSnapshot(
    ownerId: string,
    signal: AbortSignal | undefined,
    refresh: OwnerLeaseRefresh
  ): Promise<void> {
    try {
      const result = await this.store.readOwnerLease(ownerId, signal);
      const fetchedAtMs = this.monotonicNowMs();
      const deadlineMs =
        result.kind === 'found'
          ? fetchedAtMs + (result.leaseExpiresAt.getTime() - result.storeNow.getTime())
          : -Infinity;
      const refreshAtMs = Math.min(deadlineMs, fetchedAtMs + this.options.pollingIntervalMs);
      const snapshot = { result, refreshAtMs, deadlineMs };
      await this.lane.run(() => this.completeSnapshotRefresh(ownerId, refresh, snapshot));
    } catch (error) {
      await this.lane.run(() => this.failSnapshotRefresh(ownerId, refresh, error));
    }
  }

  private completeSnapshotRefresh(
    ownerId: string,
    refresh: OwnerLeaseRefresh,
    snapshot: OwnerLeaseTrackerSnapshot
  ): void {
    if (this.refreshes.get(ownerId) !== refresh) return;
    this.snapshots.set(ownerId, snapshot);
    this.refreshes.delete(ownerId);
    refresh.resolve(snapshot);
  }

  private failSnapshotRefresh(ownerId: string, refresh: OwnerLeaseRefresh, error: unknown): void {
    if (this.refreshes.get(ownerId) !== refresh) return;
    this.refreshes.delete(ownerId);
    refresh.reject(error);
  }

  private isLive(snapshot: OwnerLeaseTrackerSnapshot): boolean {
    if (snapshot.result.kind !== 'found') return false;
    if (snapshot.result.leaseExpiresAt.getTime() <= snapshot.result.storeNow.getTime()) {
      return false;
    }
    if (this.hasStoreTimeReached !== undefined) {
      return !this.hasStoreTimeReached(snapshot.result.leaseExpiresAt);
    }
    return snapshot.deadlineMs > this.monotonicNowMs();
  }
}

function deadlineForToken(
  snapshot: OwnerLeaseTrackerSnapshot,
  owner: ZLinkLocationOwnerToken
): number {
  return snapshot.result.kind === 'found' &&
    snapshot.result.token.leaseGeneration === owner.leaseGeneration
    ? snapshot.deadlineMs
    : -Infinity;
}

export class ZLinkLiveRowFilter {
  async filter<TRow>(
    rows: readonly TRow[],
    isLive: (row: TRow, signal?: AbortSignal) => Promise<boolean>,
    signal?: AbortSignal,
    include?: (row: TRow) => boolean
  ): Promise<TRow[]> {
    const live: TRow[] = [];
    for (const row of rows) {
      if ((include === undefined || include(row)) && (await isLive(row, signal))) {
        live.push(row);
      }
    }
    return live;
  }

  async resolve<TRow>(
    row: TRow | undefined,
    isLive: (row: TRow, signal?: AbortSignal) => Promise<boolean>,
    signal?: AbortSignal,
    include?: (row: TRow) => boolean
  ): Promise<TRow | undefined> {
    if (row === undefined || (include !== undefined && !include(row))) {
      return undefined;
    }
    return (await isLive(row, signal)) ? row : undefined;
  }
}
