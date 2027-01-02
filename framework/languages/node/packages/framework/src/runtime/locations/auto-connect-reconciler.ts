import { toBackendRoutingId } from '../routing-id';
import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides,
  type ZLinkResolvedLocationOptions
} from '../../contracts/Locations/Options';
import type { RoutingId } from '../../contracts/Common';
import {
  ZLinkLocationAutoConnectType,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  type ZLinkPeerLocationResolver,
  type ZLinkPeerLocation
} from './internal-location-contracts';
import { ZLinkLocationKeyCodec } from './key-codec';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import { ZLinkAutoConnectPlanner } from './auto-connect-planner';
import { ZLinkStateLane } from '../execution/state-lane';
import { routingIdsEqual } from '../routing-id';
import { ConnectError } from '@zlink-systems/zlink';
import type { ZLinkDispatchErrorSink } from '../diagnostics/dispatch-error-port';
import type {
  IZLinkAutoConnectExecutor,
  IZLinkAutoConnectPeerPublisher,
  ZLinkAutoConnectEventSink,
  ZLinkAutoConnectLocal,
  ZLinkAutoConnectTarget
} from './auto-connect-types';

const encodeRoutingIdHex = ZLinkLocationKeyCodec.encodeRoutingIdHex;

export interface ZLinkAutoConnectReconcilerOptions {
  readonly local: ZLinkAutoConnectLocal;
  readonly localRow?: ZLinkPeerLocation;
  readonly runtime: IZLinkAutoConnectPeerPublisher;
  readonly peerResolver: ZLinkPeerLocationResolver;
  readonly executor: IZLinkAutoConnectExecutor;
  readonly reconcilePeers?: boolean;
  readonly events?: ZLinkAutoConnectEventSink;
  readonly options?: ZLinkLocationOptionOverrides;
  readonly monotonicNowMs?: () => number;
  readonly errorSink: ZLinkDispatchErrorSink;
}

export class ZLinkAutoConnectReconciler {
  private readonly lane = new ZLinkStateLane();
  private readonly local: ZLinkAutoConnectLocal;
  private readonly localRow?: ZLinkPeerLocation;
  private readonly runtime: IZLinkAutoConnectPeerPublisher;
  private readonly peerResolver: ZLinkPeerLocationResolver;
  private readonly executor: IZLinkAutoConnectExecutor;
  private readonly reconcilePeers: boolean;
  private readonly events?: ZLinkAutoConnectEventSink;
  private readonly options: ZLinkResolvedLocationOptions;
  private readonly monotonicNowMs: () => number;
  private readonly errorSink: ZLinkDispatchErrorSink;
  private readonly active = new Map<string, ZLinkAutoConnectTarget>();
  private readonly pendingDisconnects = new Map<string, ZLinkAutoConnectTarget>();
  private readonly failedEndpoints = new Set<string>();
  private localGeneration = 0n;
  private localPublished = false;
  private storeFailedValue = false;
  private storeFailureStartedAtMs: number | undefined;
  private recoveryDeferUntilMs = 0;
  private deferMissingTargets = false;
  private lastPeers: readonly ZLinkPeerLocation[] = [];
  private meshMemberRidHexes?: ReadonlySet<string>;

  constructor(options: ZLinkAutoConnectReconcilerOptions) {
    this.local = options.local;
    // Normalized once here so writePeer() and the removePeer() key built in
    // unpublishLocal() below always agree on the same row identity, even
    // though writePeer() itself also normalizes on write.
    this.localRow =
      options.localRow === undefined
        ? undefined
        : { ...options.localRow, endpoint: normalizeEndpoint(options.localRow.endpoint) };
    this.runtime = options.runtime;
    this.peerResolver = options.peerResolver;
    this.executor = options.executor;
    this.reconcilePeers = options.reconcilePeers ?? true;
    this.events = options.events;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...options.options };
    this.monotonicNowMs = options.monotonicNowMs ?? (() => performance.now());
    this.errorSink = options.errorSink;
    this.executor.onDisconnected?.((endpoint) => this.recordDisconnectedEndpoint(endpoint));
  }

  get storeFailed(): boolean {
    return this.storeFailedValue;
  }

  get localPublicationReady(): boolean {
    return this.localPublished;
  }

  get activeTargets(): readonly ZLinkAutoConnectTarget[] {
    return [...this.active.values()];
  }

  shouldDeferMissingTarget(): boolean {
    return this.deferMissingTargets;
  }

  knowsPeer(nodeRid: RoutingId): boolean | undefined {
    if (this.meshMemberRidHexes === undefined) {
      return undefined;
    }
    return this.meshMemberRidHexes.has(encodeRoutingIdHex(nodeRid));
  }

  async tick(signal?: AbortSignal, canStartDiscovery?: () => boolean): Promise<void> {
    if (!(await this.publishLocalForTick(signal))) return;

    if (!this.reconcilePeers) {
      await this.lane.run(() => {
        this.storeFailedValue = false;
        this.storeFailureStartedAtMs = undefined;
      });
      return;
    }

    if (canStartDiscovery?.() === false) return;
    // The descriptor scan can publish before its exact owner reads finish. Use the
    // same decision for selection and intent removal until the next full scan (§10).
    this.deferMissingTargets =
      this.storeFailedValue || this.monotonicNowMs() < this.recoveryDeferUntilMs;
    let rows: readonly ZLinkPeerLocation[];
    try {
      rows = await this.peerResolver.listLivePeers(
        {
          autoConnectType: this.local.autoConnectType,
          meshName: this.local.meshName
        },
        signal
      );
      signal?.throwIfAborted();
    } catch {
      await this.recordStoreFailure(signal);
      return;
    }

    // A restarted Store can accept commands and return an empty live set
    // before the previous descriptor rows are rebuilt. In that case the
    // earlier publishLocal call did not observe an error, so localPublished
    // is still true even though this owner no longer has a row. Re-publish
    // only when the authoritative read proves that this local row is absent;
    // existing transport targets remain untouched during the rebuild window.
    if (
      (await this.lane.run(() => this.localPublished)) &&
      this.localRow !== undefined &&
      !rows.some((row) => routingIdsEqual(row.nodeRid, this.localRow!.nodeRid))
    ) {
      await this.lane.run(() => {
        this.localPublished = false;
      });
      if (!(await this.publishLocalForTick(signal))) return;
    }

    if (await this.lane.run(() => this.storeFailedValue)) {
      await this.lane.run(() => {
        this.storeFailedValue = false;
        this.storeFailureStartedAtMs = undefined;
        this.recoveryDeferUntilMs = this.monotonicNowMs() + this.options.ownerLeaseTtlMs;
      });
    }

    const meshMemberRidHexes = new Set(
      rows
        .map((row) => row.nodeRid)
        .filter((nodeRid): nodeRid is RoutingId => nodeRid !== undefined)
        .map((nodeRid) => encodeRoutingIdHex(nodeRid))
    );
    await this.lane.run(() => {
      this.meshMemberRidHexes = meshMemberRidHexes;
    });
    const liveDiscoveryRids = new Set(
      rows
        .map((row) => row.nodeRid)
        .filter(
          (nodeRid): nodeRid is RoutingId =>
            nodeRid !== undefined &&
            (this.local.nodeRid === undefined || !routingIdsEqual(nodeRid, this.local.nodeRid))
        )
        .map((nodeRid) => toBackendRoutingId(nodeRid))
    );
    this.executor.updateLiveDiscoveryPeers?.(liveDiscoveryRids);
    const previous = ZLinkAutoConnectPlanner.computeCandidates(this.local, this.lastPeers);
    if (this.deferMissingTargets) {
      const candidates = ZLinkAutoConnectPlanner.computeCandidates(this.local, rows);
      rows = [
        ...this.lastPeers.filter((row) => {
          const key = ZLinkAutoConnectPlanner.targetKeyOf(row);
          // A live RouteMesh descriptor replaces the prior lifecycle for its RID.
          // Recovery defers removal only when the peer was absent from the scan.
          return (
            previous.has(key) &&
            (row.autoConnectType === ZLinkLocationAutoConnectType.RouteMesh &&
            row.nodeRid !== undefined
              ? !meshMemberRidHexes.has(encodeRoutingIdHex(row.nodeRid))
              : !candidates.has(key))
          );
        }),
        ...rows
      ];
    }
    const candidates = ZLinkAutoConnectPlanner.computeCandidates(this.local, rows);
    const candidateTargets = [...candidates.values()];
    // All omissions in this scan use the same view of admitted lifecycles.
    let snapshot: ((target: ZLinkAutoConnectTarget) => boolean) | undefined;
    const isAdmitted = (target: ZLinkAutoConnectTarget): boolean => {
      snapshot ??= this.executor.admissionSnapshot?.();
      return snapshot?.(target) === true;
    };
    const expected = new Map(candidates);
    for (const [key, target] of previous) {
      if (!expected.has(key) && !hasReplacement(target, candidateTargets) && isAdmitted(target)) {
        expected.set(key, target);
      }
    }
    for (const [key, target] of await this.lane.run(() => [...this.active])) {
      if (!expected.has(key) && !hasReplacement(target, candidateTargets) && isAdmitted(target)) {
        expected.set(key, target);
      }
    }
    this.executor.expectPeers?.([...expected.values()], [...previous.values()]);
    const reportedKeys = new Set(candidateTargets.map((target) => target.targetKey));
    const previousPeersByKey = new Map(
      this.lastPeers.map((peer) => [ZLinkAutoConnectPlanner.targetKeyOf(peer), peer])
    );
    const retainedAdmitted = [...previous]
      .filter(
        ([key, target]) =>
          !reportedKeys.has(key) && !hasReplacement(target, candidateTargets) && isAdmitted(target)
      )
      .flatMap(([key]) => {
        const peer = previousPeersByKey.get(key);
        return peer === undefined ? [] : [peer];
      });
    this.lastPeers = [...rows, ...retainedAdmitted];
    this.executor.replaceNotRequired?.(
      ZLinkAutoConnectPlanner.computeNotRequired(this.local, rows)
    );

    const desired = new Map(ZLinkAutoConnectPlanner.computeDesired(this.local, rows));
    const desiredEndpoints = new Set([...desired.values()].map((target) => target.endpoint));
    const failedEndpoints = await this.lane.run(() => [...this.failedEndpoints]);
    for (const endpoint of failedEndpoints) {
      if (!desiredEndpoints.has(endpoint)) {
        await this.lane.run(() => {
          this.failedEndpoints.delete(endpoint);
        });
      }
    }
    const existingTargets = ZLinkAutoConnectPlanner.computeDesired(this.local, rows, true);
    const activeKeys = await this.lane.run(() => new Set(this.active.keys()));
    for (const [key, target] of existingTargets) {
      if (activeKeys.has(key)) desired.set(key, target);
    }
    const connectedEndpoints: string[] = [];
    const disconnectedEndpoints: string[] = [];
    for (const [key, target] of desired) {
      let current = await this.lane.run(() => this.active.get(key));
      if (
        current !== undefined &&
        current.endpoint === target.endpoint &&
        current.ownerId === target.ownerId &&
        this.executor.isDisconnected?.(current) === true
      ) {
        await this.lane.run(() => {
          this.active.delete(key);
        });
        current = undefined;
      }
      if (current === undefined) {
        const disconnecting = await this.lane.run(() => this.pendingDisconnects.get(key));
        if (
          disconnecting !== undefined &&
          this.executor.isDisconnected !== undefined &&
          !this.executor.isDisconnected(disconnecting)
        ) {
          continue;
        }
        await this.lane.run(() => {
          this.pendingDisconnects.delete(key);
        });
        await this.connectTarget(target, async () => {
          connectedEndpoints.push(target.endpoint);
          await this.lane.run(() => {
            this.active.set(key, target);
            this.failedEndpoints.delete(target.endpoint);
          });
        });
        continue;
      }

      if (current.endpoint !== target.endpoint || current.ownerId !== target.ownerId) {
        this.disconnectIfNeeded(current);
        disconnectedEndpoints.push(current.endpoint);
        await this.lane.run(() => {
          this.active.delete(key);
        });
        if (this.executor.isDisconnected !== undefined && !this.executor.isDisconnected(current)) {
          await this.lane.run(() => {
            this.pendingDisconnects.set(key, current!);
          });
          continue;
        }
        await this.lane.run(() => {
          this.pendingDisconnects.delete(key);
        });
        await this.connectTarget(target, async () => {
          connectedEndpoints.push(target.endpoint);
          await this.lane.run(() => {
            this.active.set(key, target);
            this.failedEndpoints.delete(target.endpoint);
          });
        });
      }
    }

    const activeTargets = await this.lane.run(() => [...this.active]);
    for (const [key, target] of activeTargets) {
      if (!desired.has(key)) {
        if (isAdmitted(target) && !hasReplacement(target, candidateTargets)) {
          this.executor.retireDeferredTarget?.(target);
          continue;
        }
        this.disconnectIfNeeded(target);
        disconnectedEndpoints.push(target.endpoint);
        await this.lane.run(() => {
          this.active.delete(key);
        });
        if (this.executor.isDisconnected !== undefined) {
          await this.lane.run(() => {
            this.pendingDisconnects.set(key, target);
          });
        }
      }
    }

    if (this.executor.isDisconnected !== undefined) {
      const pendingDisconnects = await this.lane.run(() => [...this.pendingDisconnects]);
      for (const [key, target] of pendingDisconnects) {
        if (!desired.has(key) && this.executor.isDisconnected(target)) {
          await this.lane.run(() => {
            this.pendingDisconnects.delete(key);
          });
        }
      }
    }

    this.publishDesiredSetChange(connectedEndpoints, disconnectedEndpoints);
  }

  async shutdown(signal?: AbortSignal): Promise<void> {
    this.disconnectPeers();
    await this.unpublishLocal(signal);
  }

  clearPeers(): void {
    this.executor.expectPeers?.(
      [],
      [...ZLinkAutoConnectPlanner.computeCandidates(this.local, this.lastPeers).values()]
    );
    this.lastPeers = [];
    this.active.clear();
    this.pendingDisconnects.clear();
  }

  disconnectPeers(): void {
    this.executor.expectPeers?.(
      [],
      [...ZLinkAutoConnectPlanner.computeCandidates(this.local, this.lastPeers).values()]
    );
    this.lastPeers = [];
    for (const target of this.active.values()) {
      this.disconnectIfNeeded(target);
    }
    this.active.clear();
    this.pendingDisconnects.clear();
  }

  async unpublishLocal(signal?: AbortSignal): Promise<void> {
    const published = await this.lane.run(() => this.prepareUnpublishLocalCore());
    if (published === undefined) return;
    await this.runtime.removePeer(published.row, published.generation, signal);
    await this.lane.run(() => {
      if (this.localGeneration === published.generation) this.localPublished = false;
    });
  }

  private disconnectIfNeeded(target: ZLinkAutoConnectTarget): void {
    if (this.executor.isDisconnected?.(target) === true) return;
    this.executor.disconnect(target);
  }

  private async publishLocalForTick(signal?: AbortSignal): Promise<boolean> {
    let published: boolean;
    try {
      published = await this.publishLocal(signal);
      signal?.throwIfAborted();
    } catch {
      await this.recordStoreFailure(signal);
      return false;
    }
    if (!published) {
      await this.recordStoreFailure(signal);
      return false;
    }
    return true;
  }

  private async publishLocal(signal?: AbortSignal): Promise<boolean> {
    signal?.throwIfAborted();
    const prepared = await this.lane.run(() => this.preparePublishLocalCore());
    if (prepared === undefined) {
      return this.localRow === undefined || (await this.lane.run(() => this.localPublished));
    }
    const claimed = await this.runtime.writePeer(
      prepared.row,
      ZLinkLocationWriteIntent.NewClaim,
      signal
    );
    if (claimed.status === ZLinkLocationWriteStatus.Stored) {
      return await this.lane.run(() => {
        signal?.throwIfAborted();
        return this.completePublishClaimCore(claimed.generation);
      });
    }

    const renewal = await this.lane.run(() => {
      signal?.throwIfAborted();
      return this.preparePublishRenewalCore(prepared.row, claimed.status);
    });
    if (renewal !== undefined) {
      const renewed = await this.runtime.writePeer(
        {
          ...prepared.row,
          generation: renewal
        },
        ZLinkLocationWriteIntent.Renew,
        signal
      );
      return await this.lane.run(() => {
        signal?.throwIfAborted();
        this.localPublished = renewed.status === ZLinkLocationWriteStatus.Stored;
        return this.localPublished;
      });
    }
    return false;
  }

  private prepareUnpublishLocalCore():
    | {
        readonly row: Pick<
          ZLinkPeerLocation,
          'autoConnectType' | 'meshName' | 'role' | 'nodeRid' | 'endpoint'
        >;
        readonly generation: bigint;
      }
    | undefined {
    if (!this.localPublished || this.localRow === undefined) return undefined;
    return {
      row: {
        autoConnectType: this.localRow.autoConnectType,
        meshName: this.localRow.meshName,
        role: this.localRow.role,
        nodeRid: this.localRow.nodeRid,
        endpoint: this.localRow.endpoint
      },
      generation: this.localGeneration
    };
  }

  private preparePublishLocalCore(): { readonly row: ZLinkPeerLocation } | undefined {
    if (this.localRow === undefined || this.localPublished) return undefined;
    return { row: this.localRow };
  }

  private completePublishClaimCore(generation: bigint): boolean {
    this.localGeneration = generation;
    this.localPublished = true;
    return true;
  }

  private preparePublishRenewalCore(
    _row: ZLinkPeerLocation,
    status: ZLinkLocationWriteStatus
  ): bigint | undefined {
    return status === ZLinkLocationWriteStatus.RejectedConflict && this.localGeneration > 0n
      ? this.localGeneration
      : undefined;
  }

  private async recordStoreFailure(signal?: AbortSignal): Promise<void> {
    const retryTargets = await this.lane.run(() =>
      signal?.aborted === true ? undefined : this.beginStoreFailureCore()
    );
    if (retryTargets === undefined) return;
    for (const [key, target] of retryTargets) {
      await this.connectTarget(target, async () => {
        await this.lane.run(() => this.completeStoreFailureConnectCore(key, target));
      });
    }
  }

  private async connectTarget(
    target: ZLinkAutoConnectTarget,
    accept: () => Promise<void>
  ): Promise<void> {
    let accepted: boolean;
    try {
      accepted = await this.executor.connect(target);
    } catch (error) {
      if (!(error instanceof ConnectError)) throw error;
      this.errorSink.reportRuntimeTaskException('auto-connect', error);
      return;
    }
    if (accepted) await accept();
  }

  private beginStoreFailureCore():
    readonly (readonly [string, ZLinkAutoConnectTarget])[] | undefined {
    const nowMs = this.monotonicNowMs();
    this.storeFailureStartedAtMs ??= nowMs;
    this.storeFailedValue = true;
    this.localPublished = false;
    if (
      this.options.storeFailureGraceMs <= 0 ||
      nowMs - this.storeFailureStartedAtMs > this.options.storeFailureGraceMs
    ) {
      return undefined;
    }
    return [...ZLinkAutoConnectPlanner.computeDesired(this.local, this.lastPeers)].filter(
      ([key, target]) => !this.active.has(key) && !this.failedEndpoints.has(target.endpoint)
    );
  }

  private completeStoreFailureConnectCore(key: string, target: ZLinkAutoConnectTarget): void {
    if (!this.active.has(key) && !this.failedEndpoints.has(target.endpoint)) {
      this.active.set(key, target);
    }
  }

  private recordDisconnectedEndpoint(endpoint: string): void {
    for (const target of this.active.values()) {
      if (target.endpoint === endpoint) {
        this.failedEndpoints.add(endpoint);
      }
    }
  }

  private publishDesiredSetChange(
    connectedEndpoints: readonly string[],
    disconnectedEndpoints: readonly string[]
  ): void {
    if (connectedEndpoints.length === 0 && disconnectedEndpoints.length === 0) {
      return;
    }
    this.events?.desiredSetChanged({
      autoConnectType: this.local.autoConnectType,
      meshName: this.local.meshName,
      connectedEndpoints,
      disconnectedEndpoints
    });
  }
}

function hasReplacement(
  target: ZLinkAutoConnectTarget,
  candidates: readonly ZLinkAutoConnectTarget[]
): boolean {
  return candidates.some(
    (candidate) =>
      (candidate.endpoint === target.endpoint &&
        candidate.nodeRid !== undefined &&
        target.nodeRid !== undefined &&
        !routingIdsEqual(candidate.nodeRid, target.nodeRid)) ||
      (candidate.nodeRid !== undefined &&
        target.nodeRid !== undefined &&
        routingIdsEqual(candidate.nodeRid, target.nodeRid) &&
        (candidate.lifecycleGeneration !== target.lifecycleGeneration ||
          candidate.endpoint !== target.endpoint))
  );
}
