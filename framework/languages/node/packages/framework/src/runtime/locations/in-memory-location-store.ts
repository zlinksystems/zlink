import { ZLinkAggregateInventoryStore } from './aggregate-inventory-store';
import { ZLinkInMemoryProviderLocationStore } from './in-memory-provider-location-store';
import { cleanupDiscardedAuthority } from './discarded-authority-cleanup';
import type { RoutingId } from '../../contracts/Common';
import { ZLinkSpotKind } from '../../contracts';
import { ZLINK_MAX_IDENTITY_TEXT_BYTES } from '../../contracts/Common/CoreTypes';
import {
  isValidPublicWeight,
  ZLINK_MAX_PUBLIC_WEIGHT
} from '../../contracts/Configuration/RegistrationBuilderPolicy';
import {
  matchesActorLocation,
  matchesPeerLocation,
  matchesRouteLocation,
  matchesSpotLocation
} from '../../location-store-integration';
import {
  ZLinkInternalMeshNodeWriteIntent,
  type ZLinkDomainLocationStore,
  type ZLinkMeshNodeWriteIntent
} from './domain-store-contract';
import { ZLinkInMemoryAuthorityStore } from './in-memory-authority-store';
import {
  ZLinkFrameworkRuntimeState,
  ZLinkLocationKind,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  ZLinkObjectRole,
  type ZLinkActorLocation,
  type ZLinkActorLocationFilter,
  type ZLinkActorLocationKey,
  type ZLinkAggregateAbortResult,
  type ZLinkAggregateCommitResult,
  type ZLinkAggregateFence,
  type ZLinkAggregatePrepareRequest,
  type ZLinkAggregatePrepareResult,
  type ZLinkAuthorityCompareExchangeResult,
  type ZLinkAuthorityKey,
  type ZLinkAuthorityMutation,
  type ZLinkAuthorityReadResult,
  type ZLinkAuthorityScanCursor,
  type ZLinkAuthorityScanResult,
  type ZLinkAuthorityStoreVersion,
  type ZLinkClientServerServerDescriptor,
  type ZLinkClientServerServerDescriptorKey,
  type ZLinkCreationOperationIdentity,
  type ZLinkCreationTerminalReadResult,
  type ZLinkFanoutPublisherDescriptor,
  type ZLinkFanoutPublisherDescriptorKey,
  type ZLinkLocationChangeStampScope,
  type ZLinkLocationOwnerToken,
  type ZLinkLocationPage,
  type ZLinkLocationWriteResult,
  type ZLinkMeshNodeDescriptor,
  type ZLinkMeshNodeDescriptorKey,
  type ZLinkObjectAbortRequest,
  type ZLinkObjectAbortResult,
  type ZLinkObjectCommitRequest,
  type ZLinkObjectCommitResult,
  type ZLinkObjectCreationCompleteRequest,
  type ZLinkObjectCreationCompleteResult,
  type ZLinkEndedOwnerReleaseIntent,
  type ZLinkObjectReserveRequest,
  type ZLinkObjectReserveResult,
  type ZLinkOwnerLeaseClaimResult,
  type ZLinkOwnerLeaseReadResult,
  type ZLinkOwnerLeaseReleaseResult,
  type ZLinkOwnerLeaseRenewResult,
  type ZLinkPageRequest,
  type ZLinkPeerLocation,
  type ZLinkPeerLocationFilter,
  type ZLinkPeerLocationKey,
  type ZLinkRouteLocation,
  type ZLinkRouteLocationFilter,
  type ZLinkRouteLocationKey,
  type ZLinkSpotLocation,
  type ZLinkSpotLocationFilter,
  type ZLinkSpotLocationKey
} from './internal-location-contracts';
import type { ZLinkFanoutLocationStore } from './internal-store-contracts';
import { ZLinkLocationKeyCodec } from './key-codec';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import {
  ZLinkOwnerLeaseReleaseDelay,
  ZLinkOwnerLeaseReleaseDelayPendingError,
  ownerLeaseReleaseDelayScope
} from './owner-lease-release-delay';
const MAX_LOCATION_GENERATION = 0x7fff_ffff_ffff_ffffn;

const MAX_DESCRIPTOR_OBJECT_CAPABILITIES = 1024;

export class ZLinkInMemoryLocationStore
  implements ZLinkDomainLocationStore, ZLinkFanoutLocationStore
{
  private readonly leases = new Map<string, InMemoryOwnerLease>();
  private readonly meshNodes = new RowTable<ZLinkMeshNodeDescriptor>();
  private readonly clientServers = new RowTable<ZLinkClientServerServerDescriptor>();
  private readonly fanoutPublishers = new RowTable<ZLinkFanoutPublisherDescriptor>();
  private readonly peers = new RowTable<ZLinkPeerLocation>();
  private readonly spots = new RowTable<ZLinkSpotLocation>();
  private readonly actors = new RowTable<ZLinkActorLocation>();
  private readonly routes = new RowTable<ZLinkRouteLocation>();
  private readonly stamps = new Map<string, bigint>();
  private ownerLeaseGeneration = 0n;
  private readonly authority: ZLinkInMemoryAuthorityStore;
  protected readonly aggregateInventory: ZLinkAggregateInventoryStore =
    new ZLinkAggregateInventoryStore(
      new ZLinkInMemoryProviderLocationStore(),
      (fence) => this.authority.aggregateState(fence),
      (fence) => {
        const state = this.authority.aggregateState(fence);
        if (state === 'committed' || state === 'aborted')
          this.authority.deleteTerminalAggregate(fence, state);
      }
    );

  async storeAggregateInventory(
    request: ZLinkAggregateFence & {
      readonly participants: ZLinkAggregatePrepareRequest['participants'];
    },
    signal?: AbortSignal
  ): Promise<string> {
    return this.aggregateInventory.store(request, signal);
  }

  async deleteAggregateInventoryIfUnclaimed(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<void> {
    await this.aggregateInventory.deleteIfAggregateMissing(fence, signal);
  }

  async readAggregateInventory(fence: ZLinkAggregateFence, digest: string, signal?: AbortSignal) {
    return this.aggregateInventory.read(fence, Buffer.from(digest, 'hex'), signal);
  }

  protected readonly ownerLeaseReleaseDelay: ZLinkOwnerLeaseReleaseDelay;

  constructor(
    private readonly now: () => Date = () => new Date(),
    monotonicNowMs: () => number = () => performance.now(),
    ownerLeaseFencingMarginMs = zlinkRuntimeDefaultLocationOptions.ownerLeaseFencingMarginMs
  ) {
    this.ownerLeaseReleaseDelay = new ZLinkOwnerLeaseReleaseDelay(
      3 * ownerLeaseFencingMarginMs,
      monotonicNowMs
    );
    const isOwnerLive = (owner: ZLinkLocationOwnerToken): boolean =>
      this.liveOwnerLease(owner.ownerId, this.now())?.token.leaseGeneration ===
      owner.leaseGeneration;
    this.authority = new ZLinkInMemoryAuthorityStore(
      {
        isOwnerLive,
        readMeshNode: (key) => this.meshNodes.rows.get(meshNodeKey(key.meshName, key.rid)),
        isTargetLive: (key, lifecycleGeneration, owner, generationTransition) => {
          const descriptor = this.meshNodes.rows.get(meshNodeKey(key.meshName, key.rid));
          return (
            descriptor !== undefined &&
            descriptor.lifecycleGeneration === lifecycleGeneration &&
            descriptor.ownerId === owner.ownerId &&
            descriptor.objectRole === ZLinkObjectRole.Server &&
            isOwnerLive(owner) &&
            (generationTransition === 'preserve' ||
              (descriptor.leaseGeneration === owner.leaseGeneration &&
                descriptor.state === ZLinkFrameworkRuntimeState.Serving))
          );
        }
      },
      now,
      this.ownerLeaseReleaseDelay
    );
  }

  get ownerLeaseReleaseDelayForTesting(): ZLinkOwnerLeaseReleaseDelay {
    return this.ownerLeaseReleaseDelay;
  }

  async readAuthority(
    key: ZLinkAuthorityKey,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityReadResult> {
    return this.authority.readAuthority(key, signal);
  }

  async compareExchangeAuthority(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: ZLinkAuthorityStoreVersion,
    mutation: ZLinkAuthorityMutation,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityCompareExchangeResult> {
    return this.authority.compareExchangeAuthority(key, expectedStoreVersion, mutation, signal);
  }

  async listAuthorities(
    prefix: string,
    cursor: ZLinkAuthorityScanCursor | undefined,
    limit: number,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityScanResult> {
    return this.authority.listAuthorities(prefix, cursor, limit, signal);
  }

  async reserve(
    request: ZLinkObjectReserveRequest,
    signal?: AbortSignal,
    deadlineUnixMs?: bigint
  ): Promise<ZLinkObjectReserveResult> {
    return this.authority.reserve(request, signal, deadlineUnixMs);
  }

  async commit(
    request: ZLinkObjectCommitRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCommitResult> {
    return this.authority.commit(request, signal);
  }

  async completeCreation(
    request: ZLinkObjectCreationCompleteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCreationCompleteResult> {
    return this.authority.completeCreation(request, signal);
  }

  async readCreationRequest(
    reservationId: string,
    signal?: AbortSignal
  ): Promise<Uint8Array | undefined> {
    return this.authority.readCreationRequest(reservationId, signal);
  }

  async readCreationTerminal(
    operation: ZLinkCreationOperationIdentity,
    signal?: AbortSignal
  ): Promise<ZLinkCreationTerminalReadResult> {
    return this.authority.readCreationTerminal(operation, signal);
  }

  async cleanupDiscardedAuthority(
    key: ZLinkAuthorityKey,
    fence: import('./lifecycle-runtime').ZLinkDiscardedAuthorityFence,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<boolean> {
    return cleanupDiscardedAuthority(
      this,
      (current) => this.authority.releaseDiscardedAuthority(key, current, fence),
      key,
      fence,
      owner,
      signal
    );
  }

  async releaseEndedReservation(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    signal?: AbortSignal,
    request?: ZLinkEndedOwnerReleaseIntent
  ): Promise<boolean> {
    return this.authority.releaseEndedReservation(key, expectedStoreVersion, signal, request);
  }

  async abort(
    request: ZLinkObjectAbortRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectAbortResult> {
    return this.authority.abort(request, signal);
  }

  async prepareAggregate(
    request: ZLinkAggregatePrepareRequest,
    signal?: AbortSignal
  ): Promise<ZLinkAggregatePrepareResult> {
    return this.authority.prepareAggregate(request, signal);
  }

  async commitAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal,
    targetAttemptGeneration?: bigint,
    representativeAuthorityKey?: ZLinkAuthorityKey
  ): Promise<ZLinkAggregateCommitResult> {
    return this.authority.commitAggregate(
      fence,
      signal,
      targetAttemptGeneration,
      representativeAuthorityKey
    );
  }

  async abortAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<ZLinkAggregateAbortResult> {
    return this.authority.abortAggregate(fence, signal);
  }

  async updateMeshNode(
    descriptor: ZLinkMeshNodeDescriptor,
    intent: ZLinkMeshNodeWriteIntent,
    _signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    validateMeshNodeDescriptor(descriptor);
    const key = meshNodeKey(descriptor.meshName, descriptor.rid);
    const releaseDelayScope = ownerLeaseReleaseDelayScope.meshNode(
      descriptor.meshName,
      String(descriptor.rid)
    );
    const current = this.meshNodes.rows.get(key);
    const lease = this.leases.get(descriptor.ownerId);
    const updatedAt = this.now();
    if (
      lease === undefined ||
      lease.token.leaseGeneration !== descriptor.leaseGeneration ||
      lease.leaseExpiresAt.getTime() <= updatedAt.getTime()
    ) {
      return rejectedConflict();
    }
    if (current === undefined) {
      if (
        intent === ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim &&
        !this.ownerLeaseReleaseDelay.allows(releaseDelayScope, undefined)
      ) {
        throw new ZLinkOwnerLeaseReleaseDelayPendingError(false);
      }
      if (
        intent !== ZLinkLocationWriteIntent.NewClaim &&
        intent !== ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim &&
        intent !== ZLinkInternalMeshNodeWriteIntent.RecoveryClaim &&
        intent !== ZLinkLocationWriteIntent.Takeover
      )
        return ignoredStale();
      this.meshNodes.rows.set(key, { ...descriptor, updatedAt });
      this.meshNodes.generations.set(key, 1n);
      this.bump(ZLinkLocationKind.Peer, descriptor.meshName);
      this.ownerLeaseReleaseDelay.clear(releaseDelayScope);
      return stored(1n, updatedAt);
    }
    const currentLease = this.leases.get(current.ownerId);
    const currentOwner = {
      ownerId: current.ownerId,
      leaseGeneration: current.leaseGeneration
    };
    const currentOwnerLive =
      currentLease !== undefined &&
      currentLease.token.leaseGeneration === current.leaseGeneration &&
      currentLease.leaseExpiresAt.getTime() > updatedAt.getTime();
    if (
      intent === ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim &&
      current.ownerId !== descriptor.ownerId
    ) {
      const claimAllowed = this.ownerLeaseReleaseDelay.allows(
        releaseDelayScope,
        currentOwner,
        currentOwnerLive
      );
      if (!currentOwnerLive && !claimAllowed) throw new ZLinkOwnerLeaseReleaseDelayPendingError();
    }
    if (
      canTakeOver(
        current.ownerId,
        current.leaseGeneration,
        currentLease,
        descriptor.ownerId,
        descriptor.leaseGeneration,
        intent,
        updatedAt
      )
    ) {
      this.ownerLeaseReleaseDelay.clear(releaseDelayScope);
      const next = (this.meshNodes.generations.get(key) ?? 0n) + 1n;
      this.meshNodes.rows.set(key, { ...descriptor, updatedAt });
      this.meshNodes.generations.set(key, next);
      this.bump(ZLinkLocationKind.Peer, descriptor.meshName);
      return stored(next, updatedAt);
    }
    if (
      current.ownerId === descriptor.ownerId &&
      current.leaseGeneration === descriptor.leaseGeneration &&
      current.lifecycleGeneration === descriptor.lifecycleGeneration &&
      descriptor.descriptorRevision === current.descriptorRevision &&
      meshNodeDescriptorFingerprint(current) === meshNodeDescriptorFingerprint(descriptor)
    ) {
      this.ownerLeaseReleaseDelay.clear(releaseDelayScope);
      return stored(this.meshNodes.generations.get(key) ?? 1n, current.updatedAt);
    }
    if (
      (intent === ZLinkLocationWriteIntent.NewClaim ||
        intent === ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim ||
        intent === ZLinkInternalMeshNodeWriteIntent.RecoveryClaim) &&
      currentLease !== undefined &&
      currentLease.leaseExpiresAt.getTime() > updatedAt.getTime()
    ) {
      return rejectedConflict();
    }
    if (
      current.ownerId !== descriptor.ownerId ||
      (current.leaseGeneration !== descriptor.leaseGeneration &&
        (intent !== ZLinkLocationWriteIntent.Renew ||
          current.leaseGeneration > descriptor.leaseGeneration)) ||
      current.lifecycleGeneration !== descriptor.lifecycleGeneration ||
      descriptor.descriptorRevision <= current.descriptorRevision ||
      meshNodeImmutableFingerprint(current) !== meshNodeImmutableFingerprint(descriptor)
    ) {
      return ignoredStale();
    }
    this.meshNodes.rows.set(key, { ...descriptor, updatedAt });
    this.bump(ZLinkLocationKind.Peer, descriptor.meshName);
    return stored(this.meshNodes.generations.get(key) ?? 1n, updatedAt);
  }

  async removeMeshNode(
    key: ZLinkMeshNodeDescriptorKey,
    owner: ZLinkLocationOwnerToken
  ): Promise<ZLinkLocationWriteStatus> {
    const encoded = meshNodeKey(key.meshName, key.rid);
    const current = this.meshNodes.rows.get(encoded);
    if (
      current === undefined ||
      current.ownerId !== owner.ownerId ||
      current.leaseGeneration !== owner.leaseGeneration
    ) {
      return ZLinkLocationWriteStatus.IgnoredStale;
    }
    this.meshNodes.rows.delete(encoded);
    this.bump(ZLinkLocationKind.Peer, key.meshName);
    return ZLinkLocationWriteStatus.Stored;
  }

  async listMeshNodes(
    meshName: string,
    page?: ZLinkPageRequest,
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> {
    signal?.throwIfAborted();
    const rows = [...this.meshNodes.rows.values()]
      .filter((row) => row.meshName === meshName)
      .map((row) => {
        return {
          ...row,
          objectCapabilities: row.objectCapabilities.map((capability) => ({ ...capability })),
          populationCapacity: this.authority.projectCapacity(row)
        };
      });
    return pageValues(rows, page ?? {}, (row) => meshNodeKey(row.meshName, row.rid));
  }

  async updateClientServer(
    descriptor: ZLinkClientServerServerDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    signal?.throwIfAborted();
    validateClientServerDescriptor(descriptor);
    const key = clientServerKey(descriptor.channelName, descriptor.serverRid);
    const current = this.clientServers.rows.get(key);
    const lease = this.leases.get(descriptor.ownerId);
    const updatedAt = this.now();
    if (
      lease === undefined ||
      lease.token.leaseGeneration !== descriptor.leaseGeneration ||
      lease.leaseExpiresAt.getTime() <= updatedAt.getTime()
    ) {
      return rejectedConflict();
    }
    if (current === undefined) {
      if (
        intent !== ZLinkLocationWriteIntent.NewClaim &&
        intent !== ZLinkLocationWriteIntent.Takeover
      )
        return ignoredStale();
      const generation = (this.clientServers.generations.get(key) ?? 0n) + 1n;
      this.clientServers.rows.set(key, { ...descriptor, updatedAt });
      this.clientServers.generations.set(key, generation);
      this.bump(ZLinkLocationKind.ClientServer, descriptor.channelName);
      return stored(generation, updatedAt);
    }
    const currentLease = this.leases.get(current.ownerId);
    if (
      canTakeOver(
        current.ownerId,
        current.leaseGeneration,
        currentLease,
        descriptor.ownerId,
        descriptor.leaseGeneration,
        intent,
        updatedAt
      )
    ) {
      const generation = (this.clientServers.generations.get(key) ?? 0n) + 1n;
      this.clientServers.rows.set(key, { ...descriptor, updatedAt });
      this.clientServers.generations.set(key, generation);
      this.bump(ZLinkLocationKind.ClientServer, descriptor.channelName);
      return stored(generation, updatedAt);
    }
    if (
      clientServerDescriptorFingerprint(current) === clientServerDescriptorFingerprint(descriptor)
    ) {
      return stored(this.clientServers.generations.get(key) ?? 1n, current.updatedAt);
    }
    if (
      current.ownerId !== descriptor.ownerId ||
      current.leaseGeneration !== descriptor.leaseGeneration ||
      current.lifecycleGeneration !== descriptor.lifecycleGeneration ||
      descriptor.descriptorRevision <= current.descriptorRevision ||
      clientServerImmutableFingerprint(current) !== clientServerImmutableFingerprint(descriptor)
    ) {
      return ignoredStale();
    }
    this.clientServers.rows.set(key, { ...descriptor, updatedAt });
    this.bump(ZLinkLocationKind.ClientServer, descriptor.channelName);
    return stored(this.clientServers.generations.get(key) ?? 1n, updatedAt);
  }

  async removeClientServer(
    key: ZLinkClientServerServerDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    signal?.throwIfAborted();
    const encoded = clientServerKey(key.channelName, key.serverRid);
    const current = this.clientServers.rows.get(encoded);
    if (
      current === undefined ||
      current.ownerId !== owner.ownerId ||
      current.leaseGeneration !== owner.leaseGeneration
    ) {
      return ZLinkLocationWriteStatus.IgnoredStale;
    }
    this.clientServers.rows.delete(encoded);
    this.bump(ZLinkLocationKind.ClientServer, key.channelName);
    return ZLinkLocationWriteStatus.Stored;
  }

  async listClientServers(
    channelName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> {
    signal?.throwIfAborted();
    return pageRows(this.clientServers, (row) => row.channelName === channelName, page);
  }

  async updateFanoutPublisher(
    descriptor: ZLinkFanoutPublisherDescriptor,
    intent: ZLinkLocationWriteIntent,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteResult> {
    signal?.throwIfAborted();
    validateFanoutPublisherDescriptor(descriptor);
    const key = fanoutPublisherKey(descriptor.channelName, descriptor.publisherRid);
    const current = this.fanoutPublishers.rows.get(key);
    const lease = this.leases.get(descriptor.ownerId);
    const updatedAt = this.now();
    if (
      lease === undefined ||
      lease.token.leaseGeneration !== descriptor.leaseGeneration ||
      lease.leaseExpiresAt.getTime() <= updatedAt.getTime()
    ) {
      return rejectedConflict();
    }
    if (current === undefined) {
      if (
        intent !== ZLinkLocationWriteIntent.NewClaim &&
        intent !== ZLinkLocationWriteIntent.Takeover
      )
        return ignoredStale();
      const generation = (this.fanoutPublishers.generations.get(key) ?? 0n) + 1n;
      this.fanoutPublishers.rows.set(key, { ...descriptor, updatedAt });
      this.fanoutPublishers.generations.set(key, generation);
      return stored(generation, updatedAt);
    }
    const currentLease = this.leases.get(current.ownerId);
    if (
      canTakeOver(
        current.ownerId,
        current.leaseGeneration,
        currentLease,
        descriptor.ownerId,
        descriptor.leaseGeneration,
        intent,
        updatedAt
      )
    ) {
      const generation = (this.fanoutPublishers.generations.get(key) ?? 0n) + 1n;
      this.fanoutPublishers.rows.set(key, { ...descriptor, updatedAt });
      this.fanoutPublishers.generations.set(key, generation);
      return stored(generation, updatedAt);
    }
    if (
      fanoutPublisherDescriptorFingerprint(current) ===
      fanoutPublisherDescriptorFingerprint(descriptor)
    ) {
      return stored(this.fanoutPublishers.generations.get(key) ?? 1n, current.updatedAt);
    }
    if (
      current.ownerId !== descriptor.ownerId ||
      current.leaseGeneration !== descriptor.leaseGeneration ||
      current.lifecycleGeneration !== descriptor.lifecycleGeneration ||
      descriptor.descriptorRevision <= current.descriptorRevision ||
      fanoutPublisherImmutableFingerprint(current) !==
        fanoutPublisherImmutableFingerprint(descriptor)
    ) {
      return ignoredStale();
    }
    this.fanoutPublishers.rows.set(key, { ...descriptor, updatedAt });
    return stored(this.fanoutPublishers.generations.get(key) ?? 1n, updatedAt);
  }

  async removeFanoutPublisher(
    key: ZLinkFanoutPublisherDescriptorKey,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkLocationWriteStatus> {
    signal?.throwIfAborted();
    const encoded = fanoutPublisherKey(key.channelName, key.publisherRid);
    const current = this.fanoutPublishers.rows.get(encoded);
    if (
      current === undefined ||
      current.ownerId !== owner.ownerId ||
      current.leaseGeneration !== owner.leaseGeneration
    ) {
      return ZLinkLocationWriteStatus.IgnoredStale;
    }
    this.fanoutPublishers.rows.delete(encoded);
    return ZLinkLocationWriteStatus.Stored;
  }

  async listFanoutPublishers(
    channelName: string,
    page: ZLinkPageRequest = {},
    signal?: AbortSignal
  ): Promise<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> {
    signal?.throwIfAborted();
    const storeNow = this.now();
    return pageRows(
      this.fanoutPublishers,
      (row) =>
        row.channelName === channelName && this.liveOwnerLease(row.ownerId, storeNow) !== undefined,
      page
    );
  }

  async updatePeer(
    peer: ZLinkPeerLocation,
    intent: ZLinkLocationWriteIntent
  ): Promise<ZLinkLocationWriteResult> {
    return this.write(
      this.peers,
      ZLinkLocationKeyCodec.encodePeerKey({
        autoConnectType: peer.autoConnectType,
        meshName: peer.meshName,
        role: peer.role,
        nodeRid: peer.nodeRid,
        endpoint: peer.endpoint
      }),
      peer,
      intent,
      peer.ownerId,
      peer.generation,
      (row) => row.ownerId,
      (row) => row.generation,
      (row, generation, updatedAt) => ({ ...row, generation, updatedAt }),
      ZLinkLocationKind.Peer,
      peer.meshName
    );
  }

  async removePeer(
    key: ZLinkPeerLocationKey,
    owner: ZLinkLocationOwnerToken
  ): Promise<ZLinkLocationWriteResult> {
    return this.remove(
      this.peers,
      ZLinkLocationKeyCodec.encodePeerKey(key),
      owner,
      (row) => row.ownerId,
      (row) => row.generation,
      ZLinkLocationKind.Peer,
      key.meshName
    );
  }

  async listPeers(filter: ZLinkPeerLocationFilter): Promise<readonly ZLinkPeerLocation[]> {
    return [...this.peers.rows.values()].filter((row) => matchesPeerLocation(row, filter));
  }

  async updateSpot(
    spot: ZLinkSpotLocation,
    intent: ZLinkLocationWriteIntent
  ): Promise<ZLinkLocationWriteResult> {
    const key = ZLinkLocationKeyCodec.encodeSpotKey({
      meshName: spot.meshName,
      spotId: spot.spotId
    });
    const updatedAt = this.now();
    const current = this.spots.rows.get(key);
    if (
      intent === ZLinkLocationWriteIntent.NewClaim &&
      current !== undefined &&
      this.liveOwnerLease(current.ownerId, updatedAt) !== undefined
    ) {
      return rejectedConflict();
    }
    if (intent === ZLinkLocationWriteIntent.Renew) {
      if (
        current === undefined ||
        current.ownerId !== spot.ownerId ||
        current.leaseGeneration !== spot.leaseGeneration
      )
        return ignoredStale();
      this.spots.rows.set(key, { ...spot, updatedAt });
      this.bump(ZLinkLocationKind.Spot, spot.meshName);
      return stored(this.spots.generations.get(key) ?? 0n, updatedAt);
    }
    if (
      current !== undefined &&
      !canTakeOver(
        current.ownerId,
        current.leaseGeneration,
        this.leases.get(current.ownerId),
        spot.ownerId,
        spot.leaseGeneration,
        intent,
        updatedAt
      )
    )
      return rejectedConflict();
    const generation = (this.spots.generations.get(key) ?? 0n) + 1n;
    this.spots.generations.set(key, generation);
    this.spots.rows.set(key, { ...spot, updatedAt });
    this.bump(ZLinkLocationKind.Spot, spot.meshName);
    return stored(generation, updatedAt);
  }

  async removeSpot(
    key: ZLinkSpotLocationKey,
    owner: ZLinkLocationOwnerToken
  ): Promise<ZLinkLocationWriteStatus> {
    const encoded = ZLinkLocationKeyCodec.encodeSpotKey(key);
    const current = this.spots.rows.get(encoded);
    const leaseGeneration = current?.leaseGeneration ?? this.spots.generations.get(encoded);
    if (
      current === undefined ||
      current.ownerId !== owner.ownerId ||
      leaseGeneration !== owner.leaseGeneration
    ) {
      return ZLinkLocationWriteStatus.IgnoredStale;
    }
    this.spots.rows.delete(encoded);
    this.bump(ZLinkLocationKind.Spot, key.meshName);
    return ZLinkLocationWriteStatus.Stored;
  }

  async resolveSpot(key: ZLinkSpotLocationKey): Promise<ZLinkSpotLocation | undefined> {
    return this.spots.rows.get(ZLinkLocationKeyCodec.encodeSpotKey(key));
  }

  async listSpots(
    filter: ZLinkSpotLocationFilter,
    page: ZLinkPageRequest = {}
  ): Promise<ZLinkLocationPage<ZLinkSpotLocation>> {
    return pageRows(this.spots, (row) => matchesSpotLocation(row, filter), page);
  }

  async updateActor(
    actor: ZLinkActorLocation,
    intent: ZLinkLocationWriteIntent
  ): Promise<ZLinkLocationWriteResult> {
    const key = ZLinkLocationKeyCodec.encodeActorKey({
      meshName: actor.meshName,
      actorId: actor.actorId
    });
    const updatedAt = this.now();
    const current = this.actors.rows.get(key);
    if (
      actor.spotKind === ZLinkSpotKind.User &&
      (current?.spotKind !== ZLinkSpotKind.User ||
        String(current.spotId) !== String(actor.spotId) ||
        current.spotGeneration !== actor.spotGeneration) &&
      !this.authority.acceptsUserSpotMembership(String(actor.spotId), actor.spotGeneration)
    )
      return rejectedConflict();
    if (
      intent === ZLinkLocationWriteIntent.NewClaim &&
      current !== undefined &&
      this.liveOwnerLease(current.ownerId, updatedAt) !== undefined
    ) {
      return rejectedConflict();
    }
    if (intent === ZLinkLocationWriteIntent.Renew) {
      if (
        current === undefined ||
        current.ownerId !== actor.ownerId ||
        current.leaseGeneration !== actor.leaseGeneration
      )
        return ignoredStale();
      this.actors.rows.set(key, { ...actor, updatedAt });
      this.bump(ZLinkLocationKind.Actor, actor.meshName);
      return stored(this.actors.generations.get(key) ?? 0n, updatedAt);
    }
    if (
      current !== undefined &&
      !canTakeOver(
        current.ownerId,
        current.leaseGeneration,
        this.leases.get(current.ownerId),
        actor.ownerId,
        actor.leaseGeneration,
        intent,
        updatedAt
      )
    )
      return rejectedConflict();
    const generation = (this.actors.generations.get(key) ?? 0n) + 1n;
    this.actors.generations.set(key, generation);
    this.actors.rows.set(key, { ...actor, updatedAt });
    this.bump(ZLinkLocationKind.Actor, actor.meshName);
    return stored(generation, updatedAt);
  }

  async removeActor(
    key: ZLinkActorLocationKey,
    owner: ZLinkLocationOwnerToken
  ): Promise<ZLinkLocationWriteStatus> {
    const encoded = ZLinkLocationKeyCodec.encodeActorKey(key);
    const current = this.actors.rows.get(encoded);
    const leaseGeneration = current?.leaseGeneration ?? this.actors.generations.get(encoded);
    if (
      current === undefined ||
      current.ownerId !== owner.ownerId ||
      leaseGeneration !== owner.leaseGeneration
    ) {
      return ZLinkLocationWriteStatus.IgnoredStale;
    }
    this.actors.rows.delete(encoded);
    this.bump(ZLinkLocationKind.Actor, key.meshName);
    return ZLinkLocationWriteStatus.Stored;
  }

  async resolveActor(key: ZLinkActorLocationKey): Promise<ZLinkActorLocation | undefined> {
    return this.actors.rows.get(ZLinkLocationKeyCodec.encodeActorKey(key));
  }

  async listActors(
    filter: ZLinkActorLocationFilter,
    page: ZLinkPageRequest = {}
  ): Promise<ZLinkLocationPage<ZLinkActorLocation>> {
    return pageRows(this.actors, (row) => matchesActorLocation(row, filter), page);
  }

  async updateRoute(
    route: ZLinkRouteLocation,
    intent: ZLinkLocationWriteIntent
  ): Promise<ZLinkLocationWriteResult> {
    return this.write(
      this.routes,
      ZLinkLocationKeyCodec.encodeRouteKey({
        routeKind: route.routeKind,
        routeKey: route.routeKey
      }),
      route,
      intent,
      route.ownerId,
      route.generation,
      (row) => row.ownerId,
      (row) => row.generation,
      (row, generation, updatedAt) => ({ ...row, generation, updatedAt }),
      ZLinkLocationKind.Route,
      undefined
    );
  }

  async removeRoute(
    key: ZLinkRouteLocationKey,
    owner: ZLinkLocationOwnerToken
  ): Promise<ZLinkLocationWriteResult> {
    return this.remove(
      this.routes,
      ZLinkLocationKeyCodec.encodeRouteKey(key),
      owner,
      (row) => row.ownerId,
      (row) => row.generation,
      ZLinkLocationKind.Route,
      undefined
    );
  }

  async resolveRoute(key: ZLinkRouteLocationKey): Promise<ZLinkRouteLocation | undefined> {
    return this.routes.rows.get(ZLinkLocationKeyCodec.encodeRouteKey(key));
  }

  async listRoutes(
    filter: ZLinkRouteLocationFilter,
    page: ZLinkPageRequest = {}
  ): Promise<ZLinkLocationPage<ZLinkRouteLocation>> {
    return pageRows(this.routes, (row) => matchesRouteLocation(row, filter), page);
  }

  async claimOwnerLease(
    ownerId: string,
    leaseTtlMs: number,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseClaimResult> {
    signal?.throwIfAborted();
    validateOwnerLeaseInput(ownerId, leaseTtlMs);
    const storeNow = this.now();
    const current = this.leases.get(ownerId);
    if (current !== undefined && current.leaseExpiresAt.getTime() > storeNow.getTime()) {
      return { kind: 'conflict' };
    }
    if (this.ownerLeaseGeneration >= MAX_LOCATION_GENERATION) {
      return { kind: 'generationExhausted' };
    }
    const token = { ownerId, leaseGeneration: ++this.ownerLeaseGeneration };
    const leaseExpiresAt = new Date(storeNow.getTime() + leaseTtlMs);
    this.leases.set(ownerId, { token, leaseExpiresAt });
    return { kind: 'claimed', token, leaseExpiresAt, storeNow };
  }

  async readOwnerLease(ownerId: string, signal?: AbortSignal): Promise<ZLinkOwnerLeaseReadResult> {
    signal?.throwIfAborted();
    if (ownerId.trim().length === 0) throw new TypeError('ownerId is required.');
    const storeNow = this.now();
    const current = this.leases.get(ownerId);
    if (current === undefined || current.leaseExpiresAt.getTime() <= storeNow.getTime()) {
      this.leases.delete(ownerId);
      return { kind: 'missing' };
    }
    return {
      kind: 'found',
      token: { ...current.token },
      leaseExpiresAt: new Date(current.leaseExpiresAt),
      storeNow
    };
  }

  async renewOwnerLease(
    token: ZLinkLocationOwnerToken,
    leaseTtlMs: number,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseRenewResult> {
    signal?.throwIfAborted();
    validateOwnerLeaseInput(token.ownerId, leaseTtlMs);
    const storeNow = this.now();
    const current = this.leases.get(token.ownerId);
    if (
      current === undefined ||
      current.leaseExpiresAt.getTime() <= storeNow.getTime() ||
      current.token.leaseGeneration !== token.leaseGeneration
    ) {
      return { kind: 'stale' };
    }
    const leaseExpiresAt = new Date(storeNow.getTime() + leaseTtlMs);
    this.leases.set(token.ownerId, { token: { ...token }, leaseExpiresAt });
    return { kind: 'renewed', leaseExpiresAt, storeNow };
  }

  async releaseOwnerLease(
    token: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<ZLinkOwnerLeaseReleaseResult> {
    signal?.throwIfAborted();
    const current = this.leases.get(token.ownerId);
    if (current === undefined || current.token.leaseGeneration !== token.leaseGeneration) {
      return 'stale';
    }
    this.leases.delete(token.ownerId);
    return 'released';
  }

  async removeAllByOwner(owner: ZLinkLocationOwnerToken, signal?: AbortSignal): Promise<bigint> {
    signal?.throwIfAborted();
    const lease = this.leases.get(owner.ownerId);
    if (
      lease === undefined ||
      lease.token.leaseGeneration !== owner.leaseGeneration ||
      lease.leaseExpiresAt.getTime() <= this.now().getTime()
    ) {
      return 0n;
    }
    return this.authority.removeAllByOwner(owner, signal);
  }

  async getChangeStamp(scope: ZLinkLocationChangeStampScope): Promise<bigint> {
    return this.stamps.get(stampKey(scope)) ?? 0n;
  }

  private write<TRow>(
    table: RowTable<TRow>,
    key: string,
    row: TRow,
    intent: ZLinkLocationWriteIntent,
    ownerId: string,
    generation: bigint,
    ownerOf: (row: TRow) => string,
    generationOf: (row: TRow) => bigint,
    finalize: (row: TRow, generation: bigint, updatedAt: Date) => TRow,
    kind: ZLinkLocationKind,
    meshName: string | undefined
  ): ZLinkLocationWriteResult {
    const updatedAt = this.now();
    const current = table.rows.get(key);

    if (
      intent === ZLinkLocationWriteIntent.NewClaim &&
      current !== undefined &&
      this.liveOwnerLease(ownerOf(current), updatedAt) !== undefined
    ) {
      return rejectedConflict();
    }

    if (
      intent === ZLinkLocationWriteIntent.NewClaim ||
      intent === ZLinkLocationWriteIntent.Takeover
    ) {
      const next = (table.generations.get(key) ?? 0n) + 1n;
      table.generations.set(key, next);
      table.rows.set(key, finalize(row, next, updatedAt));
      this.bump(kind, meshName);
      return stored(next, updatedAt);
    }

    if (
      current !== undefined &&
      ownerOf(current) === ownerId &&
      (generation === 0n || generationOf(current) === generation)
    ) {
      table.rows.set(key, finalize(row, generation, updatedAt));
      this.bump(kind, meshName);
      return stored(table.generations.get(key) ?? generation, updatedAt);
    }

    return ignoredStale();
  }

  private remove<TRow>(
    table: RowTable<TRow>,
    key: string,
    owner: ZLinkLocationOwnerToken,
    ownerOf: (row: TRow) => string,
    generationOf: (row: TRow) => bigint,
    kind: ZLinkLocationKind,
    meshName: string | undefined
  ): ZLinkLocationWriteResult {
    const current = table.rows.get(key);
    if (
      current === undefined ||
      ownerOf(current) !== owner.ownerId ||
      generationOf(current) !== owner.leaseGeneration
    ) {
      return ignoredStale();
    }

    table.rows.delete(key);
    this.bump(kind, meshName);
    return stored(owner.leaseGeneration, this.now());
  }

  private liveOwnerLease(ownerId: string, now: Date): InMemoryOwnerLease | undefined {
    const lease = this.leases.get(ownerId);
    return lease !== undefined && lease.leaseExpiresAt.getTime() > now.getTime()
      ? lease
      : undefined;
  }

  private bump(kind: ZLinkLocationKind, meshName: string | undefined): void {
    this.bumpScope({ kind, meshName });
    if (meshName !== undefined) {
      this.bumpScope({ kind });
    }
  }

  private bumpScope(scope: ZLinkLocationChangeStampScope): void {
    const key = stampKey(scope);
    this.stamps.set(key, (this.stamps.get(key) ?? 0n) + 1n);
  }
}

class RowTable<TRow> {
  readonly rows = new Map<string, TRow>();
  readonly generations = new Map<string, bigint>();
}

function validateMeshNodeDescriptor(descriptor: ZLinkMeshNodeDescriptor): void {
  if (!validDescriptorText(descriptor.meshName) || !validDescriptorText(descriptor.ownerId)) {
    throw new TypeError('MeshNode descriptor identity is required.');
  }
  if (descriptor.objectRole === ZLinkObjectRole.Server) {
    if (descriptor.entrySpotId !== undefined && !validDescriptorText(descriptor.entrySpotId)) {
      throw new TypeError(
        `MeshNode Entry Spot ID must contain 1..${ZLINK_MAX_IDENTITY_TEXT_BYTES} UTF-8 bytes.`
      );
    }
  } else if (descriptor.entrySpotId !== undefined) {
    throw new TypeError('Only Object Server descriptors may publish an Entry Spot ID.');
  }
  const maxGeneration = MAX_LOCATION_GENERATION;
  if (
    descriptor.lifecycleGeneration < 1n ||
    descriptor.lifecycleGeneration > maxGeneration ||
    descriptor.descriptorRevision < 1n ||
    descriptor.descriptorRevision > maxGeneration ||
    descriptor.leaseGeneration < 1n ||
    descriptor.leaseGeneration > maxGeneration ||
    descriptor.applicationVersion < 0n ||
    descriptor.applicationVersion > maxGeneration
  ) {
    throw new RangeError('MeshNode descriptor generations are invalid.');
  }
  const capacities = [
    descriptor.populationCapacity.actors,
    descriptor.populationCapacity.spots,
    ...descriptor.populationCapacity.spotTypes
  ];
  const values = capacities.flatMap((capacity) => [
    capacity.active,
    capacity.reserved,
    capacity.limit
  ]);
  if (
    values.some((value) => !Number.isSafeInteger(value) || value < 0) ||
    capacities.some(
      (capacity) => capacity.active + capacity.reserved > capacity.limit && capacity.limit !== 0
    ) ||
    !Number.isSafeInteger(descriptor.activationConcurrency.active) ||
    descriptor.activationConcurrency.active < 0 ||
    !Number.isSafeInteger(descriptor.activationConcurrency.limit) ||
    descriptor.activationConcurrency.limit < 1 ||
    descriptor.activationConcurrency.active > descriptor.activationConcurrency.limit ||
    !isValidPublicWeight(descriptor.placementWeight) ||
    descriptor.objectCapabilities.length > MAX_DESCRIPTOR_OBJECT_CAPABILITIES ||
    (descriptor.objectRole !== ZLinkObjectRole.Server && descriptor.objectCapabilities.length !== 0)
  ) {
    throw new RangeError('MeshNode object capacity is invalid.');
  }
  const keys = new Set<string>();
  for (const capability of descriptor.objectCapabilities) {
    if (!validDescriptorText(capability.stableType)) {
      throw new TypeError('MeshNode capability stable type is required.');
    }
    const key = `${capability.objectKind}\0${capability.stableType}`;
    if (keys.has(key)) throw new TypeError('MeshNode object capabilities must be unique.');
    keys.add(key);
    if ((capability.policy === 'snapshot') !== capability.hasSnapshotAdapter) {
      throw new TypeError('Snapshot adapter presence does not match the maintenance policy.');
    }
    if (
      !Number.isSafeInteger(capability.limit) ||
      capability.limit < 0 ||
      (capability.objectKind === 'actor' && capability.limit !== 0)
    ) {
      throw new RangeError('MeshNode capability limit is invalid.');
    }
  }
}

function validDescriptorText(value: string): boolean {
  const size = Buffer.byteLength(value, 'utf8');
  return size >= 1 && size <= ZLINK_MAX_IDENTITY_TEXT_BYTES && !value.includes('\0');
}

function meshNodeImmutableFingerprint(descriptor: ZLinkMeshNodeDescriptor): string {
  const capabilities = [...descriptor.objectCapabilities].sort((left, right) => {
    const byKind = left.objectKind.localeCompare(right.objectKind);
    return byKind !== 0 ? byKind : left.stableType.localeCompare(right.stableType);
  });
  return JSON.stringify({
    meshName: descriptor.meshName,
    rid: String(descriptor.rid),
    lifecycleGeneration: descriptor.lifecycleGeneration.toString(),
    endpoint: descriptor.endpoint,
    objectRole: descriptor.objectRole,
    entrySpotId: descriptor.entrySpotId ?? null,
    actorLimit: descriptor.populationCapacity.actors.limit,
    spotLimit: descriptor.populationCapacity.spots.limit,
    activationConcurrencyLimit: descriptor.activationConcurrency.limit,
    channelNames: Object.keys(descriptor.channelWeights).sort(),
    applicationVersion: descriptor.applicationVersion.toString(),
    spotTypes: [...descriptor.spotTypes].sort(),
    objectCapabilities: capabilities,
    securityIdentity: descriptor.securityIdentity,
    ownerId: descriptor.ownerId,
    leaseGeneration: descriptor.leaseGeneration.toString()
  });
}

function meshNodeDescriptorFingerprint(descriptor: ZLinkMeshNodeDescriptor): string {
  return JSON.stringify({
    immutable: meshNodeImmutableFingerprint(descriptor),
    descriptorRevision: descriptor.descriptorRevision.toString(),
    placementWeight: descriptor.placementWeight,
    populationCapacity: descriptor.populationCapacity,
    activationConcurrency: descriptor.activationConcurrency,
    channelWeights: Object.fromEntries(
      Object.entries(descriptor.channelWeights).sort(([left], [right]) => left.localeCompare(right))
    ),
    maintenanceWave: descriptor.maintenanceWave ?? null,
    state: descriptor.state
  });
}

interface InMemoryOwnerLease {
  readonly token: ZLinkLocationOwnerToken;
  readonly leaseExpiresAt: Date;
}

function meshNodeKey(meshName: string, rid: RoutingId): string {
  const value = typeof rid === 'string' ? rid : (rid as unknown as { toHex(): string }).toHex();
  return `${meshName.length}:${meshName}:${value.length}:${value}`;
}

function clientServerKey(channelName: string, serverRid: RoutingId): string {
  const value =
    typeof serverRid === 'string'
      ? serverRid
      : (serverRid as unknown as { toHex(): string }).toHex();
  return `${channelName.length}:${channelName}:${value.length}:${value}`;
}

function fanoutPublisherKey(channelName: string, publisherRid: RoutingId): string {
  const value =
    typeof publisherRid === 'string'
      ? publisherRid
      : (publisherRid as unknown as { toHex(): string }).toHex();
  return `${channelName.length}:${channelName}:${value.length}:${value}`;
}

function validateClientServerDescriptor(descriptor: ZLinkClientServerServerDescriptor): void {
  if (
    !validDescriptorText(descriptor.channelName) ||
    !validDescriptorText(String(descriptor.serverRid)) ||
    !validDescriptorText(descriptor.endpoint) ||
    !validDescriptorText(descriptor.securityIdentity) ||
    !validDescriptorText(descriptor.ownerId)
  ) {
    throw new TypeError('ClientServer descriptor identity and endpoint are required.');
  }
  const maxGeneration = MAX_LOCATION_GENERATION;
  if (
    descriptor.lifecycleGeneration < 1n ||
    descriptor.lifecycleGeneration > maxGeneration ||
    descriptor.descriptorRevision < 1n ||
    descriptor.descriptorRevision > maxGeneration ||
    descriptor.leaseGeneration < 1n ||
    descriptor.leaseGeneration > maxGeneration
  ) {
    throw new RangeError('ClientServer descriptor generations are invalid.');
  }
  if (!isValidPublicWeight(descriptor.weight)) {
    throw new RangeError(
      `ClientServer descriptor weight must be an integer in 0..${ZLINK_MAX_PUBLIC_WEIGHT}.`
    );
  }
}

function clientServerImmutableFingerprint(descriptor: ZLinkClientServerServerDescriptor): string {
  return JSON.stringify({
    channelName: descriptor.channelName,
    serverRid: String(descriptor.serverRid),
    lifecycleGeneration: descriptor.lifecycleGeneration.toString(),
    endpoint: descriptor.endpoint,
    securityIdentity: descriptor.securityIdentity,
    ownerId: descriptor.ownerId,
    leaseGeneration: descriptor.leaseGeneration.toString()
  });
}

function clientServerDescriptorFingerprint(descriptor: ZLinkClientServerServerDescriptor): string {
  return JSON.stringify({
    immutable: clientServerImmutableFingerprint(descriptor),
    descriptorRevision: descriptor.descriptorRevision.toString(),
    weight: descriptor.weight,
    state: descriptor.state
  });
}

function validateFanoutPublisherDescriptor(descriptor: ZLinkFanoutPublisherDescriptor): void {
  if (
    !validDescriptorText(descriptor.channelName) ||
    !validDescriptorText(String(descriptor.publisherRid)) ||
    !validDescriptorText(descriptor.endpoint) ||
    !validDescriptorText(descriptor.securityIdentity) ||
    !validDescriptorText(descriptor.ownerId)
  ) {
    throw new TypeError('Fanout publisher descriptor identity and endpoint are required.');
  }
  const maxGeneration = MAX_LOCATION_GENERATION;
  if (
    descriptor.lifecycleGeneration < 1n ||
    descriptor.lifecycleGeneration > maxGeneration ||
    descriptor.descriptorRevision < 1n ||
    descriptor.descriptorRevision > maxGeneration ||
    descriptor.leaseGeneration < 1n ||
    descriptor.leaseGeneration > maxGeneration
  ) {
    throw new RangeError('Fanout publisher descriptor generations are invalid.');
  }
}

function fanoutPublisherImmutableFingerprint(descriptor: ZLinkFanoutPublisherDescriptor): string {
  return JSON.stringify({
    channelName: descriptor.channelName,
    publisherRid: String(descriptor.publisherRid),
    lifecycleGeneration: descriptor.lifecycleGeneration.toString(),
    endpoint: descriptor.endpoint,
    securityIdentity: descriptor.securityIdentity,
    ownerId: descriptor.ownerId,
    leaseGeneration: descriptor.leaseGeneration.toString()
  });
}

function fanoutPublisherDescriptorFingerprint(descriptor: ZLinkFanoutPublisherDescriptor): string {
  return JSON.stringify({
    immutable: fanoutPublisherImmutableFingerprint(descriptor),
    descriptorRevision: descriptor.descriptorRevision.toString(),
    state: descriptor.state
  });
}

function validateOwnerLeaseInput(ownerId: string, leaseTtlMs: number): void {
  if (ownerId.trim().length === 0) throw new TypeError('ownerId is required.');
  if (!Number.isSafeInteger(leaseTtlMs) || leaseTtlMs < 1) {
    throw new RangeError('leaseTtlMs must be a positive safe integer.');
  }
}

function pageRows<TRow>(
  table: RowTable<TRow>,
  matches: (row: TRow) => boolean,
  page: ZLinkPageRequest
): ZLinkLocationPage<TRow> {
  const ordered = [...table.rows.entries()]
    .filter(([, row]) => matches(row))
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([, row]) => row);
  const offset = parseContinuationToken(page.continuationToken);
  const size =
    page.pageSize !== undefined && page.pageSize > 0 ? page.pageSize : Number.MAX_SAFE_INTEGER;
  const items = ordered.slice(offset, offset + size);
  const nextOffset = offset + items.length;
  return {
    items,
    continuationToken: nextOffset < ordered.length ? String(nextOffset) : undefined
  };
}

function pageValues<TRow>(
  rows: readonly TRow[],
  page: ZLinkPageRequest,
  key: (row: TRow) => string
): ZLinkLocationPage<TRow> {
  const ordered = [...rows].sort((left, right) => key(left).localeCompare(key(right)));
  const offset = parseContinuationToken(page.continuationToken);
  const size =
    page.pageSize !== undefined && page.pageSize > 0 ? page.pageSize : Number.MAX_SAFE_INTEGER;
  const items = ordered.slice(offset, offset + size);
  const nextOffset = offset + items.length;
  return {
    items,
    continuationToken: nextOffset < ordered.length ? String(nextOffset) : undefined
  };
}

function parseContinuationToken(token: string | undefined): number {
  if (token === undefined) {
    return 0;
  }
  const parsed = Number.parseInt(token, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 0;
}

function stampKey(scope: ZLinkLocationChangeStampScope): string {
  return `${scope.kind}:${scope.meshName ?? ''}`;
}

function stored(generation: bigint, updatedAt: Date): ZLinkLocationWriteResult {
  return { status: ZLinkLocationWriteStatus.Stored, generation, updatedAt };
}

function ignoredStale(): ZLinkLocationWriteResult {
  return { status: ZLinkLocationWriteStatus.IgnoredStale, generation: 0n, updatedAt: new Date(0) };
}

function rejectedConflict(): ZLinkLocationWriteResult {
  return {
    status: ZLinkLocationWriteStatus.RejectedConflict,
    generation: 0n,
    updatedAt: new Date(0)
  };
}

function canTakeOver(
  currentOwnerId: string,
  currentLeaseGeneration: bigint,
  currentLease: InMemoryOwnerLease | undefined,
  nextOwnerId: string,
  nextLeaseGeneration: bigint,
  intent: ZLinkMeshNodeWriteIntent,
  now: Date
): boolean {
  if (intent === ZLinkLocationWriteIntent.Takeover) {
    // Takeover is an explicit handoff operation. The row generation and the
    // next owner's lease still fence concurrent stale writes.
    return true;
  }
  const recovery = intent === ZLinkInternalMeshNodeWriteIntent.RecoveryClaim;
  if (
    intent !== ZLinkLocationWriteIntent.NewClaim &&
    intent !== ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim &&
    !recovery
  ) {
    return false;
  }
  const ownerGone =
    currentLease === undefined || currentLease.leaseExpiresAt.getTime() <= now.getTime();
  // Recovery replaces only this owner's row from an earlier lease generation.
  if (ownerGone && !recovery) return true;
  return (
    currentLease !== undefined &&
    currentOwnerId === nextOwnerId &&
    currentLeaseGeneration !== nextLeaseGeneration &&
    currentLease.token.leaseGeneration === nextLeaseGeneration
  );
}
