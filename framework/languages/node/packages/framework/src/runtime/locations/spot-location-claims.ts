import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type { RoutingId } from '../../contracts/Common';
import type {
  ZLinkAuthoritySnapshot,
  ZLinkAuthorityStoreVersion
} from './internal-location-contracts';
import {
  ZLinkLocationKind,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  type ZLinkSpotLocation
} from './internal-location-contracts';
import { ZLinkSpotKind } from '../../contracts/Spots';
import { ZLinkLocationKeyCodec } from './key-codec';
import type { IZLinkLocationLifecycleRuntime, ZLinkOwnershipLostEvent } from './lifecycle-runtime';
import type { ZLinkAuthorityStore } from './internal-store-contracts';
import { decodeAuthorityKey, encodeAuthorityKey } from './authority-key-codec';
import { OwnAuthorityWrites } from './own-authority-writes';
import { routingIdsEqual } from '../routing-id';
import {
  decodeServiceReadySpotAuthority,
  decodeServiceInstanceAuthorityPayload,
  encodeServiceInstanceAuthorityPayload
} from '../foundation/service-authority-payload-codec';
import { serviceRelocationAuthorityApplicationPayload } from '../foundation/service-relocation-runtime';

export class ZLinkSpotLocationClaims {
  private readonly spots = new Map<string, TrackedSpot>();
  private readonly executionKeys = new WeakMap<object, string>();
  readonly writes?: OwnAuthorityWrites;

  constructor(
    private readonly runtime: IZLinkLocationLifecycleRuntime,
    private readonly authorityStore?: ZLinkAuthorityStore,
    private readonly invalidateSpotRoute?: (spotId: RoutingId) => void,
    private readonly observeSpotAuthorityVersion?: (
      spotId: RoutingId,
      storeVersion: string
    ) => void,
    private readonly publishSpotRoute?: (
      spotId: RoutingId,
      authority: ZLinkAuthoritySnapshot
    ) => void
  ) {
    if (authorityStore !== undefined)
      this.writes = new OwnAuthorityWrites(authorityStore, (key, stored) =>
        this.recordAuthorityWrite(
          stored.allocation.descriptor.meshName,
          decodeAuthorityKey(key).globalId as unknown as RoutingId,
          stored
        )
      );
  }

  async claim(
    meshName: string,
    spotId: RoutingId,
    spotType: string,
    nodeRid: RoutingId,
    spotKind: ZLinkSpotKind,
    spotGeneration: bigint,
    ownerNodeGeneration: bigint,
    deactivate?: () => Promise<void>
  ): Promise<ZLinkLocationWriteStatus> {
    const row: ZLinkSpotLocation = {
      meshName,
      spotId,
      spotType,
      spotGeneration,
      ownerNodeRid: nodeRid,
      ownerNodeGeneration,
      spotKind,
      ownerId: '',
      leaseGeneration: 0n,
      updatedAt: new Date(0)
    };
    const result = await this.runtime.writeSpot(row, ZLinkLocationWriteIntent.NewClaim);
    if (result.status === ZLinkLocationWriteStatus.Stored) {
      const owner = this.runtime.currentOwnerToken;
      this.spots.set(ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId }), {
        kind: 'legacy',
        row: {
          ...row,
          ownerId: this.runtime.ownerId,
          leaseGeneration: owner?.leaseGeneration ?? row.leaseGeneration,
          updatedAt: result.updatedAt
        },
        generation: result.generation,
        deactivate
      });
    }
    return result.status;
  }

  trackInstanceAuthority(input: ZLinkTrackedInstanceAuthority): void {
    if (this.authorityStore === undefined) {
      return;
    }
    this.spots.set(
      ZLinkLocationKeyCodec.encodeSpotKey({
        meshName: input.meshName,
        spotId: input.spotId
      }),
      { kind: 'authority', ...input }
    );
    const owner = input.executionOwner?.deref();
    if (owner !== undefined) this.bindExecution(input.meshName, input.spotId, owner);
    this.observeSpotAuthorityVersion?.(input.spotId, input.storeVersion);
  }

  async release(
    meshName: string,
    spotId: RoutingId,
    expectedObjectGeneration?: bigint,
    hostShutdown = false
  ): Promise<void> {
    const key = { meshName, spotId };
    const canonical = ZLinkLocationKeyCodec.encodeSpotKey(key);
    const tracked = this.spots.get(canonical);
    if (tracked === undefined) {
      return;
    }
    if (
      expectedObjectGeneration !== undefined &&
      (tracked.kind !== 'authority' || tracked.objectGeneration !== expectedObjectGeneration)
    ) {
      return;
    }
    if (tracked.kind === 'legacy') {
      this.forget(canonical);
      await this.runtime.removeSpot(
        key,
        this.runtime.currentOwnerToken?.leaseGeneration ?? tracked.generation
      );
      this.invalidateSpotRoute?.(tracked.row.spotId);
      return;
    }
    await this.releaseAuthority(tracked, hostShutdown);
    if (this.spots.get(canonical) === tracked) {
      this.forget(canonical);
    }
    this.invalidateSpotRoute?.(tracked.spotId);
  }

  async beginInstanceClosing(
    meshName: string,
    spotId: RoutingId,
    onCommitted: () => void
  ): Promise<ZLinkInstanceClosingAuthority | undefined> {
    const canonical = ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId });
    const tracked = this.spots.get(canonical);
    const store = this.authorityStore;
    const writes = this.writes;
    if (tracked?.kind !== 'authority' || store === undefined || writes === undefined) {
      return undefined;
    }
    const key = encodeAuthorityKey('instance_spot', String(spotId));
    const current = await store.readAuthority(key);
    if (current.kind !== 'snapshot' || !matchesTrackedAuthority(current, tracked)) {
      return undefined;
    }
    const decoded = decodeServiceInstanceAuthorityPayload(
      serviceRelocationAuthorityApplicationPayload(current.payload)
    );
    if (decoded?.state !== 'ready' || decoded.activationRecovery !== undefined) {
      return undefined;
    }
    const result = await writes.write(key, current.storeVersion, {
      kind: 'put',
      generationTransition: 'preserve',
      payload: encodeServiceInstanceAuthorityPayload({
        state: 'closing',
        stableType: decoded.stableType,
        spotId: decoded.spotId,
        ownerId: decoded.ownerId,
        ownerLeaseGeneration: decoded.ownerLeaseGeneration,
        ownerMeshName: decoded.ownerMeshName,
        ownerNodeRid: decoded.ownerNodeRid,
        ownerNodeGeneration: decoded.ownerNodeGeneration
      })
    });
    if (result.kind !== 'stored') {
      return undefined;
    }
    onCommitted();
    return {
      release: () => this.release(meshName, spotId, tracked.objectGeneration),
      reincarnate: async (initialize) => {
        const reincarnated = await writes.write(key, result.storeVersion, {
          kind: 'put',
          generationTransition: 'reincarnate',
          payload: encodeServiceInstanceAuthorityPayload({ ...decoded, state: 'coldActivating' })
        });
        if (reincarnated.kind !== 'stored') {
          throw createInternalFrameworkException(
            reincarnated.kind === 'generationExhausted'
              ? ZLinkFrameworkInternalErrorKind.InvalidOperation
              : ZLinkFrameworkInternalErrorKind.SpotMoving,
            `Instance Spot '${String(spotId)}' Closing authority changed before reincarnation.`
          );
        }
        this.trackInstanceAuthority({
          ...tracked,
          objectGeneration: reincarnated.objectGeneration,
          authorityOwnerGeneration: reincarnated.authorityOwnerGeneration,
          storeVersion: reincarnated.storeVersion.value,
          authority: { ...reincarnated, kind: 'snapshot' }
        });
        this.invalidateSpotRoute?.(spotId);
        try {
          await initialize({ ...reincarnated, kind: 'snapshot', stableType: tracked.stableType });
          const ready = await writes.write(key, reincarnated.storeVersion, {
            kind: 'put',
            generationTransition: 'preserve',
            payload: encodeServiceInstanceAuthorityPayload({ ...decoded, state: 'ready' })
          });
          if (ready.kind !== 'stored') {
            throw createInternalFrameworkException(
              ready.kind === 'generationExhausted'
                ? ZLinkFrameworkInternalErrorKind.InvalidOperation
                : ZLinkFrameworkInternalErrorKind.SpotMoving,
              `Instance Spot '${String(spotId)}' reincarnation authority changed before initialization completed.`
            );
          }
          return { ...ready, kind: 'snapshot', stableType: tracked.stableType };
        } catch (error) {
          await this.release(meshName, spotId, reincarnated.objectGeneration);
          throw error;
        }
      }
    };
  }

  recordAuthorityWrite(meshName: string, spotId: RoutingId, stored: ZLinkAuthoritySnapshot): void {
    const tracked = this.spots.get(ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId }));
    const authority = tracked?.kind === 'legacy' ? tracked.authority : tracked;
    if (
      authority?.objectGeneration === stored.objectGeneration &&
      authority.authorityOwnerGeneration === stored.authorityOwnerGeneration &&
      authority.ownerId === stored.ownerId
    ) {
      const leaseReplaced = authority.ownerLeaseGeneration !== stored.ownerLeaseGeneration;
      this.confirmAuthority(meshName, spotId, stored);
      // The route this node installed is fenced by the lease. It follows a token replacement in
      // the same turn as the record, so it is current before the recovery reopens the gate.
      if (leaseReplaced) this.publishSpotRoute?.(spotId, stored);
    }
  }

  confirmAuthority(meshName: string, spotId: RoutingId, authority: ZLinkAuthoritySnapshot): void {
    const tracked = this.spots.get(ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId }));
    if (tracked !== undefined) tracked.authority = authority;
    if (tracked?.kind === 'authority') {
      tracked.storeVersion = authority.storeVersion.value;
      tracked.ownerLeaseGeneration = authority.ownerLeaseGeneration;
    } else if (tracked === undefined) {
      const spot = decodeServiceReadySpotAuthority(authority.payload);
      if (spot === undefined || spot.kind !== 'user_spot') return;
      this.spots.set(ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId }), {
        kind: 'legacy',
        authority,
        generation: authority.authorityOwnerGeneration,
        row: {
          meshName,
          spotId,
          spotType: spot.stableType,
          spotGeneration: authority.objectGeneration,
          ownerNodeRid: authority.allocation.descriptor.rid,
          ownerNodeGeneration: authority.allocation.descriptorLifecycleGeneration,
          spotKind: ZLinkSpotKind.User,
          ownerId: authority.ownerId,
          leaseGeneration: authority.ownerLeaseGeneration,
          updatedAt: authority.storeNow
        }
      });
    }
    this.observeSpotAuthorityVersion?.(spotId, authority.storeVersion.value);
  }

  recoveryAuthority(
    owner: object
  ): { key: ReturnType<typeof encodeAuthorityKey>; fence: ZLinkAuthoritySnapshot } | undefined {
    const canonical = this.executionKeys.get(owner);
    const tracked = canonical === undefined ? undefined : this.spots.get(canonical);
    if (tracked?.executionOwner?.deref() !== owner || tracked.authority === undefined)
      return undefined;
    const spotId = tracked.kind === 'authority' ? tracked.spotId : tracked.row.spotId;
    return {
      key: encodeAuthorityKey(tracked.authority.allocation.objectKind, String(spotId)),
      fence: tracked.authority
    };
  }

  bindExecution(meshName: string, id: RoutingId, owner: object): void {
    const canonical = ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId: id });
    const tracked = this.spots.get(canonical);
    if (tracked !== undefined) {
      const previous = tracked.executionOwner?.deref();
      if (previous !== undefined) this.executionKeys.delete(previous);
      tracked.executionOwner = new WeakRef(owner);
      this.executionKeys.set(owner, canonical);
    }
  }

  /** Undoes the tracking of a Spot that was never published. */
  forgetAuthority(meshName: string, spotId: RoutingId): void {
    this.forget(ZLinkLocationKeyCodec.encodeSpotKey({ meshName, spotId }));
  }

  private forget(canonical: string): void {
    const tracked = this.spots.get(canonical);
    const owner = tracked?.executionOwner?.deref();
    if (owner !== undefined) this.executionKeys.delete(owner);
    this.spots.delete(canonical);
  }

  onOwnershipLost(event: ZLinkOwnershipLostEvent): void {
    if (event.kind !== ZLinkLocationKind.Spot) {
      return;
    }
    const tracked = this.spots.get(event.key);
    const executionOwner = tracked?.executionOwner?.deref();
    if (executionOwner !== undefined) this.runtime.discardExecution?.(executionOwner);
    this.forget(event.key);
    if (tracked !== undefined) {
      this.invalidateSpotRoute?.(
        tracked.kind === 'authority' ? tracked.spotId : tracked.row.spotId
      );
    }
    if (tracked?.deactivate !== undefined) {
      void tracked.deactivate().catch(() => undefined);
    }
  }

  private async releaseAuthority(
    tracked: TrackedAuthoritySpot,
    hostShutdown: boolean
  ): Promise<void> {
    const writes = this.writes;
    if (writes === undefined) return;
    const key = encodeAuthorityKey('instance_spot', String(tracked.spotId));
    let result = await writes.write(
      key,
      { value: tracked.storeVersion } as ZLinkAuthorityStoreVersion,
      { kind: 'delete' }
    );
    if (
      result.kind === 'conflict' &&
      result.current.kind === 'snapshot' &&
      matchesTrackedAuthority(result.current, tracked)
    ) {
      result = await writes.write(key, result.current.storeVersion, {
        kind: 'delete'
      });
    }
    if (
      result.kind === 'conflict' &&
      result.current.kind === 'snapshot' &&
      !matchesTrackedAuthority(result.current, tracked)
    ) {
      return;
    }
    if (
      result.kind === 'deleted' ||
      (result.kind === 'conflict' && result.current.kind === 'missing')
    ) {
      return;
    }
    if (
      hostShutdown &&
      result.kind === 'conflict' &&
      result.current.kind === 'snapshot' &&
      matchesTrackedAuthority(result.current, tracked)
    ) {
      return;
    }
    if (result.kind === 'generationExhausted') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        `Instance Spot '${String(tracked.spotId)}' authority generation is exhausted.`
      );
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.InvalidOperation,
      `Instance Spot '${String(tracked.spotId)}' authority fence does not match.`,
      true
    );
  }
}

export interface ZLinkTrackedInstanceAuthority {
  /** The record that owner lease recovery compares with the Store. */
  authority?: ZLinkAuthoritySnapshot;
  executionOwner?: WeakRef<object>;
  readonly meshName: string;
  readonly spotId: RoutingId;
  readonly stableType: string;
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
  readonly objectGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  readonly ownerId: string;
  ownerLeaseGeneration: bigint;
  storeVersion: string;
  readonly deactivate?: () => Promise<void>;
}

export interface ZLinkInstanceClosingAuthority {
  release(): Promise<void>;
  reincarnate?(
    initialize: (
      authority: ZLinkAuthoritySnapshot & { readonly stableType: string }
    ) => Promise<void>
  ): Promise<ZLinkAuthoritySnapshot & { readonly stableType: string }>;
}

export interface ZLinkUserSpotClosingAuthority {
  readonly authorityOwnerGeneration: bigint;
  readonly readyStoreVersion: string;
  readonly closingStoreVersion: string;
  release(): Promise<void>;
}

interface TrackedLegacySpot {
  authority?: ZLinkAuthoritySnapshot;
  executionOwner?: WeakRef<object>;
  readonly kind: 'legacy';
  row: ZLinkSpotLocation;
  generation: bigint;
  readonly deactivate?: () => Promise<void>;
}

interface TrackedAuthoritySpot extends ZLinkTrackedInstanceAuthority {
  readonly kind: 'authority';
}

type TrackedSpot = TrackedLegacySpot | TrackedAuthoritySpot;

function matchesTrackedAuthority(
  snapshot: ZLinkAuthoritySnapshot,
  tracked: TrackedAuthoritySpot
): boolean {
  return (
    snapshot.objectGeneration === tracked.objectGeneration &&
    snapshot.authorityOwnerGeneration === tracked.authorityOwnerGeneration &&
    snapshot.ownerId === tracked.ownerId &&
    snapshot.ownerLeaseGeneration === tracked.ownerLeaseGeneration &&
    snapshot.allocation.state === 'active' &&
    snapshot.allocation.objectKind === 'instance_spot' &&
    snapshot.allocation.stableType === tracked.stableType &&
    snapshot.allocation.descriptor.meshName === tracked.meshName &&
    routingIdsEqual(snapshot.allocation.descriptor.rid, tracked.nodeRid) &&
    snapshot.allocation.descriptorLifecycleGeneration === tracked.nodeGeneration
  );
}
