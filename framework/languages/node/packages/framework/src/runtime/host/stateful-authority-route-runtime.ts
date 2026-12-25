import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot
} from '../../contracts/Locations/Authority';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import { routingIdsEqual } from '../routing-id';
import { decodeActorAuthorityIdentity } from '../actors';

interface ScannedAuthority {
  readonly key: ZLinkAuthorityKey;
  readonly snapshot: ZLinkAuthoritySnapshot;
}

export interface ZLinkStatefulAuthorityRouteRuntimeOptions {
  readonly store: ZLinkAuthorityStore;
  readonly creationStore?: ZLinkObjectCreationStore;
  readonly meshNodes: ReadonlyMap<string, ZLinkBackendMeshNode>;
  readonly pageSize: number;
  readonly reportError: (error: unknown) => void;
  readonly recoverActor?: (
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ) => Promise<void>;
}

/**
 * Settles what earlier lifecycles left in the Store before the host admits application messages:
 * Actors are recovered, and ended Instance Spot reservations are released (Spot messaging §4.1.1).
 */
export class ZLinkStatefulAuthorityRouteRuntime {
  constructor(private readonly options: ZLinkStatefulAuthorityRouteRuntimeOptions) {}

  async start(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    const authorities = await this.readCompleteSnapshot(signal);
    if (authorities === undefined) {
      throw new Error(
        'The initial authority recovery scan expired before a complete snapshot was read.'
      );
    }
    const actors: ZLinkAuthoritySnapshot[] = [];
    for (const { key, snapshot } of authorities) {
      await this.recoverScannedAuthority(async () => {
        if (!isActiveActor(snapshot)) return;
        const current = await this.options.store.readAuthority(key, signal);
        if (current.kind !== 'snapshot') return;
        if (current.storeVersion.value === snapshot.storeVersion.value || isActiveActor(current)) {
          actors.push(current);
        }
      });
    }
    for (const actor of actors) {
      await this.recoverScannedAuthority(() => this.options.recoverActor?.(actor, signal));
    }
    for (const { key, snapshot } of authorities) {
      if (this.isEndedInstanceReservation(snapshot)) {
        await this.releaseReservation(key, snapshot, signal);
      }
    }
  }

  private isEndedInstanceReservation({
    allocation,
    pendingCreation
  }: ZLinkAuthoritySnapshot): boolean {
    if (
      allocation.state !== 'reserved' ||
      allocation.objectKind !== 'instance_spot' ||
      pendingCreation === undefined
    ) {
      return false;
    }
    const status = this.options.meshNodes.get(allocation.descriptor.meshName)?.status();
    return (
      status !== undefined &&
      !(
        routingIdsEqual(status.routingId, allocation.descriptor.rid) &&
        status.lifecycleGeneration === allocation.descriptorLifecycleGeneration
      )
    );
  }

  private async releaseReservation(
    key: ZLinkAuthorityKey,
    snapshot: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void> {
    const store = this.options.creationStore;
    if (store?.releaseEndedReservation === undefined)
      throw new Error('Reservation lifecycle recovery requires a Location repository.');
    // The release checks that the owner ended and that the record is still this version.
    await store.releaseEndedReservation(key, snapshot.storeVersion.value, signal);
  }

  private async recoverScannedAuthority(
    operation: () => Promise<unknown> | undefined
  ): Promise<void> {
    try {
      await operation();
    } catch (error) {
      if (!(
        error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost
      )) {
        throw error;
      }
      this.options.reportError(error);
    }
  }

  private async readCompleteSnapshot(
    signal?: AbortSignal
  ): Promise<readonly ScannedAuthority[] | undefined> {
    const authorities = new Map<string, ScannedAuthority>();
    let cursor: Parameters<ZLinkAuthorityStore['listAuthorities']>[1];
    do {
      const page = await this.options.store.listAuthorities(
        '',
        cursor,
        this.options.pageSize,
        signal
      );
      if (page.kind === 'scanExpired') return undefined;
      for (const entry of page.items) authorities.set(entry.key.value, entry);
      cursor = page.nextCursor;
    } while (cursor !== undefined);
    return [...authorities.values()];
  }
}

/** Throws `DataLost` for an active Actor whose payload cannot be read. */
function isActiveActor({ allocation, payload, objectGeneration }: ZLinkAuthoritySnapshot): boolean {
  if (allocation.state !== 'active' || allocation.objectKind !== 'actor') return false;
  decodeActorAuthorityIdentity(payload, objectGeneration);
  return true;
}
