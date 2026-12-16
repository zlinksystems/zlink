import { encodeAuthorityRecord } from './authority-record-codec';
import {
  adjustCapacity,
  capacityAvailable,
  capacityKey,
  emptyCapacityRecord,
  projectCapacity,
  type CapacityRecord
} from './placement-capacity';
import { isDeepStrictEqual } from 'node:util';
import {
  commitAuthorityRelocation,
  encodeAuthorityAggregate,
  replaceAuthorityRelocationAttempt,
  standaloneActorOwnerChange
} from './authority-relocation-record';
import { selectRelocationRepresentativeAuthorityKey } from './authority-key-codec';
import { sameAuthorityIncarnation, type ZLinkDiscardedAuthorityFence } from './lifecycle-runtime';
import { routingIdsEqual } from '../routing-id';
import { CREATION_TERMINAL_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import { UINT64_MAX } from '@zlink-systems/stream-wire';
import { ZLINK_MAX_ROUTING_ID_BYTES } from '../../contracts/Common/CoreTypes';
import {
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_VALUE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_KEYS
} from '../../contracts/Locations/Stores';
import { randomUUID } from 'node:crypto';
import { describeCreationRequest } from './creation-request-record';
import { ZLinkFrameworkException, ZLinkFrameworkErrorKind } from '../../contracts';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import { SHA256_DIGEST_BYTES } from '../foundation/actor-join-recovery-codec';
import type {
  ZLinkAggregateAbortResult,
  ZLinkAggregateCommitResult,
  ZLinkAggregateFence,
  ZLinkAggregatePrepareRequest,
  ZLinkAggregatePrepareResult,
  ZLinkAuthorityCompareExchangeResult,
  ZLinkAuthorityKey,
  ZLinkAuthorityMutation,
  ZLinkAuthorityReadResult,
  ZLinkAuthorityScanCursor,
  ZLinkAuthorityScanResult,
  ZLinkAuthoritySnapshot,
  ZLinkAuthorityStoreVersion,
  ZLinkCapacityVector,
  ZLinkLocationOwnerToken,
  ZLinkMeshNodeDescriptor,
  ZLinkMeshNodeDescriptorKey,
  ZLinkObjectAbortRequest,
  ZLinkObjectAbortResult,
  ZLinkObjectCommitRequest,
  ZLinkObjectCommitResult,
  ZLinkObjectCreationCompleteRequest,
  ZLinkObjectCreationCompleteResult,
  ZLinkEndedOwnerReleaseIntent,
  ZLinkObjectReserveRequest,
  ZLinkObjectReserveResult,
  ZLinkCreationOperationIdentity,
  ZLinkCreationTerminalPublication,
  ZLinkCreationTerminalReadResult,
  ZLinkCreationTerminalRecord,
  ZLinkPlacementAllocation
} from './internal-location-contracts';
import { encodeAuthorityKey } from './authority-key-codec';
import { requireDisabledCreationPolicy } from './ended-authority-creation-policy';
import { ZLinkOwnerLeaseReleaseDelay } from './owner-lease-release-delay';
import { creationTerminalPreimage } from './opaque-record-key';
import {
  ServiceRelocationAuthorityPayloadCodec,
  serviceRelocationAuthorityApplicationPayload
} from '../foundation/service-relocation-runtime';
import { decodeServiceReadySpotAuthority } from '../foundation/service-authority-payload-codec';
import { decodeActorAuthorityPayload } from '../actors/actor-authority-payload-codec';
import { projectRelocationAuthorityPayload } from './authority-payload-projection';
import { ZLinkSpotKind } from '../../contracts';
import { ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS } from '../foundation/service-wire-constants';

const MAX_GENERATION = 0x7fff_ffff_ffff_ffffn;

const CREATION_TERMINAL_RETENTION_MS = ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS;
const MAX_U64 = UINT64_MAX;
const relocationAuthorityCodec = new ServiceRelocationAuthorityPayloadCodec();

export interface ZLinkInMemoryAuthorityValidation {
  readMeshNode?(key: ZLinkMeshNodeDescriptorKey): ZLinkMeshNodeDescriptor | undefined;
  isOwnerLive(owner: ZLinkLocationOwnerToken): boolean;
  isTargetLive(
    descriptor: ZLinkMeshNodeDescriptorKey,
    lifecycleGeneration: bigint,
    owner: ZLinkLocationOwnerToken,
    generationTransition?: 'preserve'
  ): boolean;
}

interface AuthorityRow {
  snapshot: StoredSnapshot;
  creation?: {
    readonly reservationId: string;
    readonly target: CreationTarget;
    terminal?: 'committed' | 'rejected' | 'failed' | 'aborted';
  };
}

type StoredSnapshot = Omit<ZLinkAuthoritySnapshot, 'kind' | 'storeNow'>;

interface CreationTarget {
  readonly descriptor: ZLinkMeshNodeDescriptorKey;
  readonly lifecycleGeneration: bigint;
  readonly owner: ZLinkLocationOwnerToken;
}

interface AggregateRecord {
  readonly request: ZLinkAggregatePrepareRequest;
  readonly fence: ZLinkAggregateFence;
  state: 'prepared' | 'committed' | 'aborted';
}

/**
 * In-memory reference provider for the provider-owned authority state machine.
 * Opaque payload bytes are copied but never parsed.
 */
export class ZLinkInMemoryAuthorityStore {
  private readonly rows = new Map<string, AuthorityRow>();
  private readonly creationTerminals = new Map<
    string,
    'committed' | 'rejected' | 'failed' | 'aborted'
  >();
  private readonly creationRequests = new Map<string, Uint8Array>();
  private readonly operationTerminals = new Map<string, ZLinkCreationTerminalRecord>();
  private readonly aggregates = new Map<string, AggregateRecord>();
  private readonly capacities = new Map<string, CapacityRecord>();
  private storeVersion = 0n;
  private objectGeneration = 0n;
  private ownerGeneration = 0n;
  private scanRevision = 0n;

  constructor(
    private readonly validation: ZLinkInMemoryAuthorityValidation,
    private readonly now: () => Date = () => new Date(),
    private readonly ownerLeaseReleaseDelay = new ZLinkOwnerLeaseReleaseDelay(
      3 * zlinkRuntimeDefaultLocationOptions.ownerLeaseFencingMarginMs
    )
  ) {}

  async readAuthority(
    key: ZLinkAuthorityKey,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityReadResult> {
    signal?.throwIfAborted();
    const value = requireText(key.value, 'authority key');
    return this.read(value);
  }

  async compareExchangeAuthority(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: ZLinkAuthorityStoreVersion,
    mutation: ZLinkAuthorityMutation,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityCompareExchangeResult> {
    signal?.throwIfAborted();
    const keyValue = requireText(key.value, 'authority key');
    validateAuthorityMutation(mutation);
    const row = this.rows.get(keyValue);
    if (
      row === undefined ||
      row.snapshot.allocation.state !== 'active' ||
      row.snapshot.storeVersion.value !== expectedStoreVersion.value
    ) {
      return { kind: 'conflict', current: this.read(keyValue) };
    }

    if (mutation.kind === 'delete') {
      if (!this.isOwnerLive(row.snapshot)) {
        return { kind: 'conflict', current: this.read(keyValue) };
      }
      const nextVersion = this.tryNextStoreVersion();
      if (nextVersion === undefined) return { kind: 'generationExhausted' };
      this.adjustCapacity('active', row.snapshot.allocation, -1);
      this.rows.delete(keyValue);
      this.scanRevision++;
      return { kind: 'deleted', storeVersion: version(nextVersion), storeNow: this.now() };
    }

    if (mutation.kind === 'newOwner') {
      return this.publishStandaloneActorOwner(key, row, mutation);
    }
    if (mutation.kind === 'rebindOwnerLease') {
      const currentOwner = {
        ownerId: row.snapshot.ownerId,
        leaseGeneration: row.snapshot.ownerLeaseGeneration
      };
      if (
        !sameOwner(mutation.expectedOwner, currentOwner) ||
        !this.validation.isTargetLive(
          row.snapshot.allocation.descriptor,
          row.snapshot.allocation.descriptorLifecycleGeneration,
          mutation.targetOwner,
          'preserve'
        )
      ) {
        return { kind: 'conflict', current: this.read(keyValue) };
      }
      if (this.storeVersion >= MAX_GENERATION) return { kind: 'generationExhausted' };
      const snapshot = {
        ...row.snapshot,
        ownerLeaseGeneration: mutation.targetOwner.leaseGeneration,
        storeVersion: version(this.storeVersion + 1n),
        payload: Buffer.from(mutation.payload),
        ...(mutation.relocation === undefined
          ? {}
          : { relocation: structuredClone(mutation.relocation) ?? undefined })
      };
      checkAuthorityRecord(snapshot, row.creation?.terminal);
      this.storeVersion++;
      row.snapshot = snapshot;
      this.scanRevision++;
      return this.stored(row.snapshot);
    }
    if (mutation.kind === 'restore') {
      if (
        !sameOwner(mutation.expectedOwner, {
          ownerId: row.snapshot.ownerId,
          leaseGeneration: row.snapshot.ownerLeaseGeneration
        })
      ) {
        return { kind: 'conflict', current: this.read(keyValue) };
      }
      if (this.storeVersion >= MAX_GENERATION) return { kind: 'generationExhausted' };
      const snapshot = {
        ...row.snapshot,
        storeVersion: version(this.storeVersion + 1n),
        payload: Buffer.from(mutation.payload),
        ...(mutation.relocation === undefined
          ? {}
          : { relocation: structuredClone(mutation.relocation) ?? undefined })
      };
      checkAuthorityRecord(snapshot, row.creation?.terminal);
      this.storeVersion++;
      row.snapshot = snapshot;
      this.scanRevision++;
      return this.stored(row.snapshot);
    }
    if (!this.isOwnerLive(row.snapshot)) {
      return { kind: 'conflict', current: this.read(keyValue) };
    }
    const actor =
      row.snapshot.allocation.objectKind === 'actor'
        ? decodeActorAuthorityPayload(
            serviceRelocationAuthorityApplicationPayload(mutation.payload)
          )
        : undefined;
    const previousActor =
      actor === undefined
        ? undefined
        : decodeActorAuthorityPayload(
            serviceRelocationAuthorityApplicationPayload(row.snapshot.payload)
          );
    if (
      actor?.currentSpotKind === ZLinkSpotKind.User &&
      (previousActor?.currentSpotKind !== ZLinkSpotKind.User ||
        previousActor.currentSpotId !== actor.currentSpotId ||
        previousActor.currentSpotGeneration !== actor.currentSpotGeneration)
    ) {
      const membershipFailure = this.userSpotMembershipFailure(
        actor.currentSpotId,
        actor.currentSpotGeneration
      );
      if (membershipFailure !== undefined)
        return { kind: 'conflict', current: this.read(keyValue), membershipFailure };
    }
    const reincarnating = mutation.generationTransition === 'reincarnate';
    if (
      reincarnating &&
      (this.objectGeneration >= MAX_GENERATION || this.ownerGeneration >= MAX_GENERATION)
    ) {
      return { kind: 'generationExhausted' };
    }
    if (this.storeVersion >= MAX_GENERATION) return { kind: 'generationExhausted' };
    const snapshot = {
      ...row.snapshot,
      ...(reincarnating
        ? {
            objectGeneration: this.objectGeneration + 1n,
            authorityOwnerGeneration: this.ownerGeneration + 1n
          }
        : {}),
      storeVersion: version(this.storeVersion + 1n),
      payload: Buffer.from(mutation.payload),
      ...(mutation.relocation === undefined
        ? {}
        : { relocation: structuredClone(mutation.relocation) ?? undefined })
    };
    checkAuthorityRecord(snapshot, row.creation?.terminal);
    this.storeVersion++;
    if (reincarnating) {
      this.objectGeneration = snapshot.objectGeneration;
      this.ownerGeneration = snapshot.authorityOwnerGeneration;
    }
    row.snapshot = snapshot;
    this.scanRevision++;
    return this.stored(row.snapshot);
  }

  private publishStandaloneActorOwner(
    key: ZLinkAuthorityKey,
    row: AuthorityRow,
    mutation: Extract<ZLinkAuthorityMutation, { kind: 'newOwner' }>
  ): ZLinkAuthorityCompareExchangeResult {
    const current = this.read(key.value);
    if (this.hasPreparedAggregate(key.value)) return { kind: 'conflict', current };
    const change = standaloneActorOwnerChange(key, row.snapshot, mutation);
    if (change === undefined || !this.validation.isOwnerLive(change.owner)) {
      return { kind: 'conflict', current };
    }
    const { actor, owner, allocation, relocation } = change;
    const source = row.snapshot.allocation;
    const sameCapacity =
      capacityKey(source.descriptor.meshName, String(source.descriptor.rid)).value ===
      capacityKey(allocation.descriptor.meshName, String(allocation.descriptor.rid)).value;
    if (!sameCapacity && !this.hasPlacementCapacity(allocation))
      return { kind: 'conflict', current };
    if (actor.currentSpotKind === ZLinkSpotKind.User) {
      const membershipFailure = this.userSpotMembershipFailure(
        actor.currentSpotId,
        actor.currentSpotGeneration
      );
      if (membershipFailure !== undefined) return { kind: 'conflict', current, membershipFailure };
    }
    if (this.ownerGeneration >= MAX_GENERATION || this.storeVersion >= MAX_GENERATION) {
      return { kind: 'generationExhausted' };
    }
    const snapshot = {
      ...row.snapshot,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      allocation,
      relocation,
      storeVersion: version(this.storeVersion + 1n),
      authorityOwnerGeneration: this.ownerGeneration + 1n,
      payload: Buffer.from(mutation.payload)
    };
    checkAuthorityRecord(snapshot, row.creation?.terminal);
    if (!sameCapacity) {
      this.adjustCapacity('active', source, -1);
      this.adjustCapacity('active', allocation, 1);
    }
    this.storeVersion++;
    this.ownerGeneration = snapshot.authorityOwnerGeneration;
    row.snapshot = snapshot;
    this.scanRevision++;
    return this.stored(row.snapshot);
  }

  async listAuthorities(
    prefix: string,
    cursor: ZLinkAuthorityScanCursor | undefined,
    limit: number,
    signal?: AbortSignal
  ): Promise<ZLinkAuthorityScanResult> {
    signal?.throwIfAborted();
    if (!Number.isInteger(limit) || limit < 1 || limit > ZLINK_PROVIDER_MAX_PAGE_SIZE) {
      throw new RangeError(`Authority scan limit must be in 1..${ZLINK_PROVIDER_MAX_PAGE_SIZE}.`);
    }
    const decoded =
      cursor === undefined
        ? { revision: this.scanRevision, offset: 0, prefix }
        : decodeCursor(cursor.encoded);
    if (decoded.revision !== this.scanRevision || decoded.prefix !== prefix) {
      return { kind: 'scanExpired' };
    }
    const rows = [...this.rows.entries()]
      .filter(([key]) => key.startsWith(prefix))
      .sort(([left], [right]) => left.localeCompare(right));
    const selected = rows.slice(decoded.offset, decoded.offset + limit);
    const nextOffset = decoded.offset + selected.length;
    return {
      kind: 'page',
      items: selected.map(([key, row]) => ({
        key: authorityKey(key),
        snapshot: this.snapshot(row.snapshot)
      })),
      nextCursor:
        nextOffset < rows.length ? scanCursor(this.scanRevision, nextOffset, prefix) : undefined
    };
  }

  async removeAllByOwner(owner: ZLinkLocationOwnerToken, signal?: AbortSignal): Promise<bigint> {
    signal?.throwIfAborted();
    let removed = 0;
    for (const [key, row] of [...this.rows.entries()]) {
      if (
        row.snapshot.ownerId !== owner.ownerId ||
        row.snapshot.ownerLeaseGeneration !== owner.leaseGeneration
      )
        continue;
      if (row.snapshot.allocation.state === 'active') {
        this.adjustCapacity('active', row.snapshot.allocation, -1);
      } else {
        this.adjustCapacity('pending', row.snapshot.allocation, -1);
      }
      this.removeCreationRequest(row.snapshot);
      this.rows.delete(key);
      removed += 1;
    }
    if (removed > 0) this.scanRevision++;
    return BigInt(removed);
  }

  async releaseDiscardedAuthority(
    key: ZLinkAuthorityKey,
    current: ZLinkAuthoritySnapshot,
    fence: ZLinkDiscardedAuthorityFence
  ): Promise<boolean> {
    return this.tryReleaseEndedReservation(key, current.storeVersion.value, { discarded: fence });
  }

  async releaseEndedReservation(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    signal?: AbortSignal,
    request?: ZLinkEndedOwnerReleaseIntent
  ): Promise<boolean> {
    signal?.throwIfAborted();
    return this.tryReleaseEndedReservation(key, expectedStoreVersion, request);
  }

  acceptsUserSpotMembership(spotId: string, objectGeneration: bigint): boolean {
    return this.userSpotMembershipFailure(spotId, objectGeneration) === undefined;
  }

  private hasPreparedAggregate(key: string): boolean {
    for (const { state, request } of this.aggregates.values()) {
      if (
        state === 'prepared' &&
        request.participants.some(({ authorityKey }) => authorityKey.value === key)
      )
        return true;
    }
    return false;
  }

  private userSpotMembershipFailure(
    spotId: string,
    objectGeneration: bigint
  ): ZLinkFrameworkErrorKind.NotFound | ZLinkFrameworkErrorKind.Unavailable | undefined {
    const key = encodeAuthorityKey('user_spot', spotId).value;
    const row = this.rows.get(key);
    if (row === undefined) return ZLinkFrameworkErrorKind.NotFound;
    return !this.hasPreparedAggregate(key) &&
      row.snapshot.allocation.objectKind === 'user_spot' &&
      row.snapshot.allocation.state === 'active' &&
      row.snapshot.objectGeneration === objectGeneration &&
      decodeServiceReadySpotAuthority(row.snapshot.payload)?.kind === 'user_spot' &&
      this.isOwnerLive(row.snapshot)
      ? undefined
      : ZLinkFrameworkErrorKind.Unavailable;
  }

  private tryReleaseEndedReservation(
    key: ZLinkAuthorityKey,
    expectedStoreVersion: string,
    request?: ZLinkEndedOwnerReleaseIntent | { readonly discarded: ZLinkDiscardedAuthorityFence }
  ): boolean {
    const discarded =
      request !== undefined && 'discarded' in request ? request.discarded : undefined;
    const creation = request !== undefined && 'key' in request ? request : undefined;
    const current = this.rows.get(key.value);
    if (current === undefined) return false;
    if (
      discarded !== undefined &&
      !sameAuthorityIncarnation(this.read(key.value) as ZLinkAuthoritySnapshot, discarded)
    )
      return true;
    const actor =
      current.snapshot.allocation.objectKind === 'actor'
        ? decodeActorAuthorityPayload(
            serviceRelocationAuthorityApplicationPayload(current.snapshot.payload)
          )
        : undefined;
    const actorClosing = actor?.state === 'closing';
    if (
      current.snapshot.storeVersion.value !== expectedStoreVersion ||
      (current.snapshot.allocation.state === 'active'
        ? request === undefined && !actorClosing
        : current.creation === undefined)
    )
      return false;
    let members: string[] = [];
    let factoryKey: ZLinkMeshNodeDescriptorKey | undefined;
    let factoryDescriptor: ZLinkMeshNodeDescriptor | undefined;
    if (current.snapshot.allocation.state === 'active') {
      let unavailable = false;
      for (const aggregate of this.aggregates.values()) {
        if (
          aggregate.state === 'prepared' &&
          aggregate.request.participants.some(
            (participant) => participant.authorityKey.value === key.value
          )
        )
          unavailable = true;
      }
      unavailable ||=
        current.snapshot.relocation !== undefined ||
        relocationAuthorityCodec.read(current.snapshot.payload) !== undefined;
      const owner = {
        ownerId: current.snapshot.ownerId,
        leaseGeneration: current.snapshot.ownerLeaseGeneration
      };
      const spot =
        current.snapshot.allocation.objectKind === 'actor'
          ? undefined
          : decodeServiceReadySpotAuthority(current.snapshot.payload);
      if (discarded === undefined && current.snapshot.allocation.objectKind !== 'actor') {
        unavailable ||=
          spot === undefined ||
          spot.kind !== creation?.key.kind ||
          spot.stableType !== creation.intent.stableType ||
          spot.spotId !== creation.key.globalId ||
          spot.activationRecovery !== undefined;
      }
      const releaseCandidate =
        !unavailable &&
        (discarded !== undefined ||
          (request === undefined && actorClosing) ||
          (creation !== undefined &&
            creation.key.kind === current.snapshot.allocation.objectKind &&
            creation.intent.stableType === current.snapshot.allocation.stableType &&
            (spot !== undefined || actor?.state === 'ready' || actorClosing)));
      const ownerLive = this.validation.isOwnerLive(owner);
      if (ownerLive) return false;
      if (!releaseCandidate && creation === undefined) return false;
      if (!releaseCandidate)
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Object owner lease is unavailable.'
        );
      if (creation !== undefined && !actorClosing) {
        factoryKey = { meshName: creation.target.meshName, rid: creation.target.nodeRid };
        factoryDescriptor = this.validation.readMeshNode?.(factoryKey);
        requireDisabledCreationPolicy(
          current.snapshot.allocation,
          creation.target.nodeLifecycleGeneration,
          factoryDescriptor
        );
      }
      const releaseAllowed = actorClosing || this.ownerLeaseReleaseDelay.allowsAuthority(owner);
      if (discarded === undefined && spot?.kind === 'user_spot') {
        members = this.endedSpotMembers(key.value, current.snapshot, spot.spotId, factoryKey);
      }
      if (discarded !== undefined && !releaseAllowed) return false;
      if (!releaseAllowed)
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'Object owner lease release is waiting for the invalid lease delay.'
        );
    } else {
      if (
        this.validation.isTargetLive(
          current.snapshot.allocation.descriptor,
          current.snapshot.allocation.descriptorLifecycleGeneration,
          {
            ownerId: current.snapshot.ownerId,
            leaseGeneration: current.snapshot.ownerLeaseGeneration
          }
        )
      )
        return false;
    }
    // Descriptor writes replace the row object, which is the in-memory version fence.
    if (
      factoryKey !== undefined &&
      this.validation.readMeshNode?.(factoryKey) !== factoryDescriptor
    )
      return false;
    this.adjustCapacity(
      current.snapshot.allocation.state === 'active' ? 'active' : 'pending',
      current.snapshot.allocation,
      -1
    );
    this.removeCreationRequest(current.snapshot);
    this.rows.delete(key.value);
    for (const memberKey of members) {
      const member = this.rows.get(memberKey)!;
      this.adjustCapacity('active', member.snapshot.allocation, -1);
      this.rows.delete(memberKey);
    }
    if (current.snapshot.allocation.state === 'reserved' && current.creation !== undefined)
      this.creationTerminals.set(current.creation.reservationId, 'aborted');
    this.scanRevision++;
    return true;
  }

  /**
   * Every Actor membership of the old User Spot incarnation must belong to an ended-owner
   * member (location runtime §6.1): a steady Ready, activated authority outside any aggregate
   * with an invalid owner lease. The release must fit one provider batch; its key set mirrors
   * the provider repository batch (authorities, owner leases, descriptor and capacity records).
   */
  private endedSpotMembers(
    spotKey: string,
    spot: StoredSnapshot,
    spotId: string,
    factoryKey?: ZLinkMeshNodeDescriptorKey
  ): string[] {
    const descriptorKey = (descriptor: ZLinkMeshNodeDescriptorKey) =>
      `${descriptor.meshName}\0${String(descriptor.rid)}`;
    const batchKeys = new Set<string>([
      `authority:${spotKey}`,
      `owner:${spot.ownerId}`,
      `descriptor:${descriptorKey(spot.allocation.descriptor)}`,
      capacityKey(spot.allocation.descriptor.meshName, String(spot.allocation.descriptor.rid)).value
    ]);
    if (factoryKey !== undefined) batchKeys.add(`descriptor:${descriptorKey(factoryKey)}`);
    const members: string[] = [];
    let memberReleasePending = false;
    let unavailableMember = false;
    for (const [memberKey, row] of this.rows) {
      if (row.snapshot.allocation.objectKind !== 'actor') continue;
      const actor = decodeActorAuthorityPayload(
        serviceRelocationAuthorityApplicationPayload(row.snapshot.payload)
      );
      if (
        actor?.currentSpotKind !== ZLinkSpotKind.User ||
        actor.currentSpotId !== spotId ||
        actor.currentSpotGeneration !== spot.objectGeneration
      )
        continue;
      if (
        row.snapshot.allocation.state !== 'active' ||
        this.hasPreparedAggregate(memberKey) ||
        row.snapshot.relocation !== undefined ||
        relocationAuthorityCodec.read(row.snapshot.payload) !== undefined ||
        actor.state !== 'ready'
      ) {
        unavailableMember = true;
        continue;
      }
      const memberOwner = {
        ownerId: row.snapshot.ownerId,
        leaseGeneration: row.snapshot.ownerLeaseGeneration
      };
      if (
        this.validation.isOwnerLive(memberOwner) ||
        !this.ownerLeaseReleaseDelay.allowsAuthority(memberOwner)
      ) {
        memberReleasePending = true;
        continue;
      }
      members.push(memberKey);
      batchKeys.add(`authority:${memberKey}`);
      batchKeys.add(`owner:${row.snapshot.ownerId}`);
      const { meshName, rid } = row.snapshot.allocation.descriptor;
      batchKeys.add(capacityKey(meshName, String(rid)).value);
    }
    if (unavailableMember)
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'User Spot still has a relocating or unactivated member.'
      );
    if (memberReleasePending)
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'User Spot member owner lease release is waiting for the invalid lease delay.'
      );
    if (batchKeys.size > ZLINK_PROVIDER_MAX_WRITE_KEYS)
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'User Spot member release exceeds one Location Store batch.'
      );
    return members;
  }

  async reserve(
    request: ZLinkObjectReserveRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectReserveResult> {
    signal?.throwIfAborted();
    validateReserve(request);
    const { content, bytes } = describeCreationRequest(request);
    const key = creationKey(request.key);
    const current = this.rows.get(key);
    const target = creationTarget(request);
    const allocation: ZLinkPlacementAllocation = {
      state: 'reserved',
      objectKind: request.key.kind,
      stableType: request.intent.stableType,
      descriptor: target.descriptor,
      descriptorLifecycleGeneration: target.lifecycleGeneration,
      capacity: cloneCapacity(request.capacity)
    };
    const reservationId = randomUUID();
    const candidate = {
      payload: Buffer.from(request.creatingPayload),
      objectGeneration: this.objectGeneration + 1n,
      authorityOwnerGeneration: this.ownerGeneration + 1n,
      ownerId: target.owner.ownerId,
      ownerLeaseGeneration: target.owner.leaseGeneration,
      allocation,
      pendingCreation: { reservationId, ...content }
    };
    checkAuthorityRecord(candidate);
    if (current !== undefined) {
      if (
        current.snapshot.allocation.objectKind !== request.key.kind ||
        current.snapshot.allocation.stableType !== request.intent.stableType
      ) {
        return { kind: 'typeMismatch', current: this.snapshot(current.snapshot) };
      }
      if (
        !this.tryReleaseEndedReservation(
          encodeAuthorityKey(request.key.kind, request.key.globalId),
          current.snapshot.storeVersion.value,
          request
        )
      )
        return current.snapshot.allocation.state === 'active'
          ? { kind: 'alreadyExists', current: this.snapshot(current.snapshot) }
          : { kind: 'conflict', current: this.read(key) };
    }
    if (
      !this.validation.isTargetLive(target.descriptor, target.lifecycleGeneration, target.owner)
    ) {
      return { kind: 'conflict', current: this.read(key) };
    }
    if (!this.hasPlacementCapacity(allocation)) {
      return { kind: 'placementCapacityExhausted' };
    }
    if (
      this.storeVersion >= MAX_GENERATION ||
      this.objectGeneration >= MAX_GENERATION ||
      this.ownerGeneration >= MAX_GENERATION
    ) {
      return { kind: 'generationExhausted' };
    }
    const snapshot = { ...candidate, storeVersion: version(++this.storeVersion) };
    this.objectGeneration = candidate.objectGeneration;
    this.ownerGeneration = candidate.authorityOwnerGeneration;
    this.rows.set(key, {
      snapshot,
      creation: {
        reservationId,
        target
      }
    });
    if (bytes !== undefined) this.creationRequests.set(reservationId, bytes);
    this.adjustCapacity('pending', allocation, 1);
    this.scanRevision++;
    return { kind: 'reserved', reservationId, creating: this.snapshot(snapshot) };
  }

  async commit(
    request: ZLinkObjectCommitRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCommitResult> {
    signal?.throwIfAborted();
    if (request.key.kind === 'actor') {
      throw new TypeError('Actor creation must use completeCreation.');
    }
    const terminal = this.creationTerminals.get(request.reservationId);
    const key = creationKey(request.key);
    const row = this.rows.get(key);
    if (terminal === 'committed' && row?.snapshot.allocation.state === 'active') {
      return { kind: 'alreadyCommitted', ready: this.snapshot(row.snapshot) };
    }
    if (
      row === undefined ||
      row.snapshot.allocation.state !== 'reserved' ||
      row.creation?.reservationId !== request.reservationId ||
      row.snapshot.storeVersion.value !== request.expectedStoreVersion ||
      !sameCreationTarget(row.creation.target, request.target) ||
      !this.validation.isTargetLive(
        row.creation.target.descriptor,
        row.creation.target.lifecycleGeneration,
        row.creation.target.owner
      )
    ) {
      return { kind: 'stale' };
    }
    if (this.storeVersion >= MAX_GENERATION) return { kind: 'generationExhausted' };
    const pending = row.snapshot.allocation;
    const ready = readyAuthoritySnapshot(
      row.snapshot,
      request.readyPayload,
      this.storeVersion + 1n
    );
    this.storeVersion++;
    this.adjustCapacity('pending', pending, -1);
    this.adjustCapacity('active', ready.allocation, 1);
    this.removeCreationRequest(row.snapshot);
    row.snapshot = ready;
    row.creation.terminal = 'committed';
    this.creationTerminals.set(request.reservationId, 'committed');
    this.scanRevision++;
    return { kind: 'committed', ready: this.snapshot(row.snapshot) };
  }

  async completeCreation(
    request: ZLinkObjectCreationCompleteRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectCreationCompleteResult> {
    signal?.throwIfAborted();
    if (
      request.key.kind !== 'actor' &&
      !(request.key.kind === 'user_spot' && request.completion.kind !== 'created')
    ) {
      throw new TypeError(
        'Creation terminal requires an Actor creation or an unsuccessful User Spot request.'
      );
    }
    const terminalRecord = validateTerminalForMutation(request.completion.terminal, this.now())!;
    const existingTerminal = this.operationTerminals.get(
      creationOperationKey(terminalRecord.operation)
    );
    if (
      existingTerminal !== undefined &&
      existingTerminal.expiresAt.getTime() > this.now().getTime()
    ) {
      return {
        kind: 'alreadyCompleted',
        terminal: copyTerminalRecord(existingTerminal)
      };
    }
    const reservationTerminal = this.creationTerminals.get(request.reservationId);
    if (
      reservationTerminal === 'committed' ||
      reservationTerminal === 'rejected' ||
      reservationTerminal === 'failed'
    ) {
      const retained = this.operationTerminals.get(creationOperationKey(terminalRecord.operation));
      return retained === undefined
        ? { kind: 'stale' }
        : { kind: 'alreadyCompleted', terminal: copyTerminalRecord(retained) };
    }
    const key = creationKey(request.key);
    const row = this.rows.get(key);
    if (
      row === undefined ||
      row.snapshot.allocation.objectKind !== request.key.kind ||
      row.snapshot.allocation.state !== 'reserved' ||
      row.creation?.reservationId !== request.reservationId ||
      row.snapshot.storeVersion.value !== request.expectedStoreVersion ||
      !sameCreationTarget(row.creation.target, request.target) ||
      !this.validation.isTargetLive(
        row.creation.target.descriptor,
        row.creation.target.lifecycleGeneration,
        row.creation.target.owner
      )
    ) {
      return { kind: 'stale' };
    }
    if (!this.creationTerminalAvailable(terminalRecord)) {
      return { kind: 'stale' };
    }
    const actor =
      request.completion.kind === 'created'
        ? decodeActorAuthorityPayload(
            serviceRelocationAuthorityApplicationPayload(request.completion.readyPayload)
          )
        : undefined;
    if (
      actor?.currentSpotKind === ZLinkSpotKind.User &&
      !this.acceptsUserSpotMembership(actor.currentSpotId, actor.currentSpotGeneration)
    )
      return { kind: 'stale' };
    if (this.storeVersion >= MAX_GENERATION) return { kind: 'generationExhausted' };
    const snapshot =
      request.completion.kind === 'created'
        ? readyAuthoritySnapshot(
            row.snapshot,
            request.completion.readyPayload,
            this.storeVersion + 1n
          )
        : undefined;
    this.storeVersion++;
    this.adjustCapacity('pending', row.snapshot.allocation, -1);
    let ready: ZLinkAuthoritySnapshot | undefined;
    this.removeCreationRequest(row.snapshot);
    if (snapshot !== undefined) {
      this.adjustCapacity('active', snapshot.allocation, 1);
      row.snapshot = snapshot;
      row.creation.terminal = 'committed';
      this.creationTerminals.set(request.reservationId, 'committed');
      ready = this.snapshot(row.snapshot);
    } else if (request.completion.kind !== 'created') {
      this.rows.delete(key);
      row.creation.terminal = request.completion.kind;
      this.creationTerminals.set(request.reservationId, request.completion.kind);
    }
    this.operationTerminals.set(creationOperationKey(terminalRecord.operation), terminalRecord);
    this.scanRevision++;
    const terminal = copyTerminalRecord(terminalRecord);
    return request.completion.kind === 'created'
      ? { kind: 'created', ready: ready!, terminal }
      : { kind: request.completion.kind, terminal };
  }

  async readCreationRequest(
    reservationId: string,
    signal?: AbortSignal
  ): Promise<Uint8Array | undefined> {
    signal?.throwIfAborted();
    const bytes = this.creationRequests.get(reservationId);
    return bytes === undefined ? undefined : Buffer.from(bytes);
  }

  private removeCreationRequest(snapshot: StoredSnapshot): void {
    if (
      snapshot.allocation.objectKind !== 'instance_spot' &&
      snapshot.pendingCreation !== undefined
    ) {
      this.creationRequests.delete(snapshot.pendingCreation.reservationId);
    }
  }

  async readCreationTerminal(
    operation: ZLinkCreationOperationIdentity,
    signal?: AbortSignal
  ): Promise<ZLinkCreationTerminalReadResult> {
    signal?.throwIfAborted();
    validateCreationOperation(operation);
    const key = creationOperationKey(operation);
    const record = this.operationTerminals.get(key);
    if (record === undefined) return { kind: 'missing', storeNow: this.now() };
    if (record.expiresAt.getTime() <= this.now().getTime()) {
      this.operationTerminals.delete(key);
      return { kind: 'missing', storeNow: this.now() };
    }
    return { kind: 'found', terminalEnvelope: Buffer.from(record.terminalEnvelope) };
  }

  private creationTerminalAvailable(record: ZLinkCreationTerminalRecord): boolean {
    const key = creationOperationKey(record.operation);
    const existing = this.operationTerminals.get(key);
    if (existing === undefined) return true;
    if (existing.expiresAt.getTime() <= this.now().getTime()) {
      this.operationTerminals.delete(key);
      return true;
    }
    return false;
  }

  async abort(
    request: ZLinkObjectAbortRequest,
    signal?: AbortSignal
  ): Promise<ZLinkObjectAbortResult> {
    signal?.throwIfAborted();
    const terminal = this.creationTerminals.get(request.reservationId);
    if (terminal === 'aborted') return { kind: 'alreadyAborted' };
    const key = creationKey(request.key);
    const row = this.rows.get(key);
    if (
      row === undefined ||
      row.snapshot.allocation.state !== 'reserved' ||
      row.creation?.reservationId !== request.reservationId ||
      row.snapshot.storeVersion.value !== request.expectedStoreVersion ||
      !sameCreationTarget(row.creation.target, request.target)
    ) {
      return { kind: 'stale' };
    }
    this.adjustCapacity('pending', row.snapshot.allocation, -1);
    this.removeCreationRequest(row.snapshot);
    this.rows.delete(key);
    this.creationTerminals.set(request.reservationId, 'aborted');
    this.scanRevision++;
    return { kind: 'aborted' };
  }

  aggregateState(fence: ZLinkAggregateFence): 'prepared' | 'committed' | 'aborted' | undefined {
    return this.aggregates.get(
      aggregateRecordKey(fence.aggregateId.value, fence.aggregateGeneration)
    )?.state;
  }

  deleteTerminalAggregate(fence: ZLinkAggregateFence, state: 'committed' | 'aborted'): void {
    const key = aggregateRecordKey(fence.aggregateId.value, fence.aggregateGeneration);
    if (this.aggregates.get(key)?.state !== state) return;
    this.aggregates.delete(key);
    this.scanRevision++;
  }

  async prepareAggregate(
    request: ZLinkAggregatePrepareRequest,
    signal?: AbortSignal
  ): Promise<ZLinkAggregatePrepareResult> {
    signal?.throwIfAborted();
    validateAggregateRequest(request);
    if (
      request.participants.some(({ relocation }) => relocation !== undefined) &&
      request.representativeAuthorityKey?.value !==
        selectRelocationRepresentativeAuthorityKey(
          request.participants.map(({ authorityKey }) => authorityKey)
        ).value
    )
      return { kind: 'conflict' };
    const aggregateKey = aggregateRecordKey(request.aggregateId.value, request.aggregateGeneration);
    const existing = this.aggregates.get(aggregateKey);
    if (existing !== undefined) {
      if (existing.state === 'prepared' && sameAggregateRequest(existing.request, request)) {
        if (request.participants.every(({ relocation }) => relocation === undefined)) {
          return { kind: 'alreadyPrepared', fence: existing.fence };
        }
        if (request.representativeAuthorityKey === undefined) return { kind: 'conflict' };
        const representative = request.participants.find(
          ({ authorityKey }) => authorityKey.value === request.representativeAuthorityKey!.value
        );
        if (representative === undefined) return { kind: 'conflict' };
        const representativeRow = this.rows.get(representative.authorityKey.value);
        if (representativeRow === undefined) return { kind: 'conflict' };
        const currentRelocation = representativeRow.snapshot.relocation;
        const replacement = replaceAuthorityRelocationAttempt(
          currentRelocation,
          representative.relocation
        );
        if (replacement !== undefined && replacement !== currentRelocation) {
          if (this.storeVersion >= MAX_GENERATION) return { kind: 'generationExhausted' };
          const snapshot = {
            ...representativeRow.snapshot,
            storeVersion: version(this.storeVersion + 1n),
            relocation: replacement
          };
          checkAuthorityRecord(snapshot, representativeRow.creation?.terminal);
          this.storeVersion++;
          representativeRow.snapshot = snapshot;
        } else if (
          replacement === undefined &&
          !(currentRelocation === undefined && representative.relocation === undefined)
        ) {
          return { kind: 'conflict' };
        }
        return { kind: 'alreadyPrepared', fence: existing.fence };
      }
      return existing.state === 'committed' ? { kind: 'stale' } : { kind: 'conflict' };
    }
    if (
      !this.validation.isTargetLive(
        request.targetDescriptor,
        request.targetDescriptorLifecycleGeneration,
        request.targetOwner
      )
    ) {
      return { kind: 'conflict' };
    }
    const target = aggregateTargetAllocation(request);
    if (!this.hasPlacementCapacity(target)) {
      return { kind: 'conflict' };
    }
    let sourceCapacity: ZLinkCapacityVector = { actors: 0, spots: 0 };
    for (const participant of request.participants) {
      const row = this.rows.get(participant.authorityKey.value);
      if (
        row === undefined ||
        row.snapshot.allocation.state !== 'active' ||
        row.snapshot.storeVersion.value !== participant.expectedStoreVersion.value
      ) {
        return { kind: 'conflict' };
      }
      if (participant.ownerTransition === 'preserve') {
        if (!this.isOwnerLive(row.snapshot)) return { kind: 'conflict' };
        continue;
      }
      sourceCapacity = addCapacity(sourceCapacity, row.snapshot.allocation.capacity);
    }
    if (!sameCapacity(sourceCapacity, request.capacity)) return { kind: 'conflict' };
    const fence: ZLinkAggregateFence = {
      aggregateId: request.aggregateId,
      aggregateGeneration: request.aggregateGeneration
    };
    const updates = request.participants.flatMap((participant) => {
      if (participant.relocation === undefined) return [];
      const row = this.rows.get(participant.authorityKey.value)!;
      const snapshot = { ...row.snapshot, relocation: structuredClone(participant.relocation) };
      checkAuthorityRecord(snapshot, row.creation?.terminal);
      return [{ row, snapshot }];
    });
    this.adjustCapacity('pending', target, 1);
    for (const { row, snapshot } of updates) row.snapshot = snapshot;
    this.aggregates.set(aggregateKey, {
      request: cloneAggregateRequest(request),
      fence,
      state: 'prepared'
    });
    return { kind: 'prepared', fence };
  }

  async commitAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal,
    targetAttemptGeneration?: bigint,
    representativeAuthorityKey?: ZLinkAuthorityKey
  ): Promise<ZLinkAggregateCommitResult> {
    signal?.throwIfAborted();
    const key = aggregateRecordKey(fence.aggregateId.value, fence.aggregateGeneration);
    const aggregate = this.aggregates.get(key);
    if (aggregate === undefined) return { kind: 'stale' };
    if (aggregate.state === 'committed') return { kind: 'alreadyCommitted' };
    if (aggregate.state !== 'prepared') return { kind: 'stale' };
    if (
      aggregate.request.participants.some(
        ({ relocation }) => relocation?.relocationId === fence.aggregateId.value
      ) &&
      (targetAttemptGeneration === undefined || representativeAuthorityKey === undefined)
    )
      return { kind: 'stale' };
    if (
      representativeAuthorityKey !== undefined &&
      representativeAuthorityKey.value !==
        selectRelocationRepresentativeAuthorityKey(
          aggregate.request.participants.map(({ authorityKey }) => authorityKey)
        ).value
    )
      return { kind: 'stale' };
    let versionsNeeded = 0n;
    let ownersNeeded = 0n;
    const rows: Array<{
      readonly participant: ZLinkAggregatePrepareRequest['participants'][number];
      readonly row: AuthorityRow;
      readonly changesOwner: boolean;
      readonly relocation: StoredSnapshot['relocation'];
    }> = [];
    for (const participant of aggregate.request.participants) {
      const row = this.rows.get(participant.authorityKey.value);
      const isRepresentative = participant.authorityKey.value === representativeAuthorityKey?.value;
      const representativeAttemptChanged =
        isRepresentative && row?.snapshot.relocation?.relocationId === fence.aggregateId.value;
      if (
        row === undefined ||
        row.snapshot.allocation.state !== 'active' ||
        (!representativeAttemptChanged &&
          row.snapshot.storeVersion.value !== participant.expectedStoreVersion.value)
      ) {
        return { kind: 'stale' };
      }
      const actor =
        row.snapshot.allocation.objectKind === 'actor'
          ? decodeActorAuthorityPayload(
              serviceRelocationAuthorityApplicationPayload(participant.authorityPayload)
            )
          : undefined;
      if (actor?.currentSpotKind === ZLinkSpotKind.User) {
        const participantSpot = aggregate.request.participants.find(
          (candidate) =>
            candidate.authorityKey.value ===
            encodeAuthorityKey('user_spot', actor.currentSpotId).value
        );
        if (participantSpot === undefined) {
          if (!this.acceptsUserSpotMembership(actor.currentSpotId, actor.currentSpotGeneration))
            return { kind: 'stale' };
        } else {
          const spot = this.rows.get(participantSpot.authorityKey.value);
          if (
            spot?.snapshot.allocation.objectKind !== 'user_spot' ||
            spot.snapshot.objectGeneration !== actor.currentSpotGeneration
          )
            return { kind: 'stale' };
        }
      }
      if (participant.ownerTransition === 'newOwner') {
        if (!this.validation.isOwnerLive(aggregate.request.targetOwner)) return { kind: 'stale' };
        ownersNeeded++;
      } else if (!this.isOwnerLive(row.snapshot)) {
        return { kind: 'stale' };
      }
      versionsNeeded++;
      const committedRelocation = commitAuthorityRelocation(
        row.snapshot.relocation,
        fence.aggregateId.value,
        participant.authorityKey.value === representativeAuthorityKey?.value
          ? targetAttemptGeneration
          : undefined
      );
      if (
        participant.authorityKey.value === representativeAuthorityKey?.value &&
        row.snapshot.relocation !== undefined &&
        (targetAttemptGeneration === undefined || committedRelocation === undefined)
      ) {
        return { kind: 'stale' };
      }
      rows.push({
        participant,
        row,
        changesOwner: participant.ownerTransition === 'newOwner',
        relocation: committedRelocation ?? row.snapshot.relocation
      });
    }
    if (
      this.storeVersion + versionsNeeded > MAX_GENERATION ||
      this.ownerGeneration + ownersNeeded > MAX_GENERATION
    ) {
      return { kind: 'generationExhausted' };
    }
    let storeVersion = this.storeVersion;
    let ownerGeneration = this.ownerGeneration;
    const owner = aggregate.request.targetOwner;
    const projectedRows = rows.map(({ participant, row, changesOwner, relocation }) => {
      const snapshot = {
        ...row.snapshot,
        storeVersion: version(++storeVersion),
        relocation,
        payload: Buffer.from(
          projectRelocationAuthorityPayload(participant.authorityPayload, {
            owner,
            descriptor: aggregate.request.targetDescriptor,
            nodeGeneration: aggregate.request.targetDescriptorLifecycleGeneration,
            objectGeneration: row.snapshot.objectGeneration,
            ownerTransition: participant.ownerTransition
          })
        ),
        ...(changesOwner && {
          authorityOwnerGeneration: ++ownerGeneration,
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration,
          allocation: {
            ...row.snapshot.allocation,
            descriptor: { ...aggregate.request.targetDescriptor },
            descriptorLifecycleGeneration: aggregate.request.targetDescriptorLifecycleGeneration,
            capacity: cloneCapacity(row.snapshot.allocation.capacity)
          }
        })
      };
      checkAuthorityRecord(snapshot, row.creation?.terminal);
      return { row, snapshot, changesOwner };
    });
    this.storeVersion = storeVersion;
    this.ownerGeneration = ownerGeneration;
    for (const { row, snapshot, changesOwner } of projectedRows) {
      if (changesOwner) this.adjustCapacity('active', row.snapshot.allocation, -1);
      row.snapshot = snapshot;
    }
    const aggregateTarget = aggregateTargetAllocation(aggregate.request);
    this.adjustCapacity('pending', aggregateTarget, -1);
    this.adjustCapacity('active', aggregateTarget, 1);
    aggregate.state = 'committed';
    this.scanRevision++;
    return { kind: 'committed' };
  }

  async abortAggregate(
    fence: ZLinkAggregateFence,
    signal?: AbortSignal
  ): Promise<ZLinkAggregateAbortResult> {
    signal?.throwIfAborted();
    const key = aggregateRecordKey(fence.aggregateId.value, fence.aggregateGeneration);
    const aggregate = this.aggregates.get(key);
    if (aggregate === undefined) return { kind: 'stale' };
    if (aggregate.state === 'aborted') return { kind: 'alreadyAborted' };
    if (aggregate.state !== 'prepared') return { kind: 'stale' };
    this.adjustCapacity('pending', aggregateTargetAllocation(aggregate.request), -1);
    aggregate.state = 'aborted';
    return { kind: 'aborted' };
  }

  private read(key: string): ZLinkAuthorityReadResult {
    const row = this.rows.get(key);
    return row === undefined
      ? { kind: 'missing', storeNow: this.now() }
      : this.snapshot(row.snapshot);
  }

  private snapshot(snapshot: StoredSnapshot): ZLinkAuthoritySnapshot {
    return {
      kind: 'snapshot',
      ...snapshot,
      payload: Buffer.from(snapshot.payload),
      ...(snapshot.relocation === undefined
        ? {}
        : { relocation: structuredClone(snapshot.relocation) }),
      allocation: cloneAllocation(snapshot.allocation),
      ...(snapshot.pendingCreation === undefined
        ? {}
        : {
            pendingCreation: {
              ...snapshot.pendingCreation,
              requestSha256: Buffer.from(snapshot.pendingCreation.requestSha256)
            }
          }),
      storeNow: this.now()
    };
  }

  private stored(snapshot: StoredSnapshot): ZLinkAuthorityCompareExchangeResult {
    const value = this.snapshot(snapshot);
    const { kind: _, ...stored } = value;
    return { kind: 'stored', ...stored };
  }

  private isOwnerLive(snapshot: StoredSnapshot): boolean {
    return this.validation.isTargetLive(
      snapshot.allocation.descriptor,
      snapshot.allocation.descriptorLifecycleGeneration,
      { ownerId: snapshot.ownerId, leaseGeneration: snapshot.ownerLeaseGeneration }
    );
  }

  private hasPlacementCapacity(allocation: ZLinkPlacementAllocation): boolean {
    if (this.validation.readMeshNode === undefined) return true;
    const descriptor = this.validation.readMeshNode(allocation.descriptor);
    if (descriptor === undefined) return false;
    return capacityAvailable(
      descriptor,
      allocation.capacity,
      this.readCapacity(allocation.descriptor)
    );
  }

  private readCapacity(descriptor: ZLinkMeshNodeDescriptorKey): CapacityRecord {
    const key = capacityKey(descriptor.meshName, String(descriptor.rid)).value;
    return this.capacities.get(key) ?? emptyCapacityRecord();
  }

  private adjustCapacity(
    bucket: keyof CapacityRecord,
    allocation: ZLinkPlacementAllocation,
    direction: 1 | -1
  ): void {
    const { meshName, rid } = allocation.descriptor;
    const key = capacityKey(meshName, String(rid)).value;
    const current = this.capacities.get(key) ?? emptyCapacityRecord();
    const usage = adjustCapacity(current[bucket], allocation.capacity, direction);
    const next = { ...current, [bucket]: usage };
    if (
      next.active.actors === 0 &&
      next.active.spots === 0 &&
      next.pending.actors === 0 &&
      next.pending.spots === 0 &&
      Object.keys(next.active.spotTypes).length === 0 &&
      Object.keys(next.pending.spotTypes).length === 0
    ) {
      this.capacities.delete(key);
    } else {
      this.capacities.set(key, next);
    }
  }

  projectCapacity(
    descriptor: ZLinkMeshNodeDescriptor
  ): ZLinkMeshNodeDescriptor['populationCapacity'] {
    return projectCapacity(descriptor.populationCapacity, this.readCapacity(descriptor));
  }

  private tryNextStoreVersion(): bigint | undefined {
    return this.storeVersion >= MAX_GENERATION ? undefined : ++this.storeVersion;
  }
}

function checkAuthorityRecord(
  snapshot: Parameters<typeof encodeAuthorityRecord>[0]['snapshot'],
  terminal?: NonNullable<AuthorityRow['creation']>['terminal']
): void {
  encodeAuthorityRecord({ snapshot, terminal });
}

function readyAuthoritySnapshot(
  current: StoredSnapshot,
  payload: Uint8Array,
  storeVersion: bigint
): StoredSnapshot {
  const snapshot: StoredSnapshot = {
    ...current,
    pendingCreation: undefined,
    storeVersion: version(storeVersion),
    payload: Buffer.from(payload),
    allocation: { ...current.allocation, state: 'active' }
  };
  checkAuthorityRecord(snapshot, 'committed');
  return snapshot;
}

export function validateAuthorityMutation(mutation: ZLinkAuthorityMutation): void {
  if (mutation.kind === 'newOwner') return;
  if (mutation.relocation != null) encodeAuthorityAggregate(undefined, mutation.relocation);
  if (mutation.kind === 'delete' || mutation.kind === 'restore') return;
  if (mutation.kind === 'rebindOwnerLease') {
    if (
      mutation.expectedOwner.ownerId !== mutation.targetOwner.ownerId ||
      mutation.expectedOwner.leaseGeneration === mutation.targetOwner.leaseGeneration ||
      mutation.expectedOwner.leaseGeneration <= 0n ||
      mutation.targetOwner.leaseGeneration <= 0n
    ) {
      throw new TypeError(
        'Authority lease rebind must retain the owner and change the lease generation.'
      );
    }
    return;
  }
  const generationTransition = (mutation as { readonly generationTransition?: unknown })
    .generationTransition;
  if (generationTransition !== 'preserve' && generationTransition !== 'reincarnate') {
    throw new TypeError('Authority generation transition is invalid.');
  }
}

function validateReserve(request: ZLinkObjectReserveRequest): void {
  requireText(request.key.globalId, 'object global ID');
  requireText(request.intent.stableType, 'stable type');
  validateCapacityVector(request.capacity);
  const { intent } = request;
  if (!('requestBytes' in intent)) {
    requireText(intent.requestContentReference, 'creation content reference');
    if (
      intent.requestSha256.byteLength !== SHA256_DIGEST_BYTES ||
      intent.requestEncodedSize < 0n ||
      intent.requestEncodedSize > BigInt(ZLINK_PROVIDER_MAX_VALUE_BYTES)
    ) {
      throw new TypeError('Object creation content receipt is invalid.');
    }
  }
}

function validateCreationOperation(operation: ZLinkCreationOperationIdentity): void {
  const sourceRid = String(operation.sourceNodeRid);
  const sourceRidBytes = Buffer.byteLength(sourceRid, 'utf8');
  if (
    sourceRidBytes < 1 ||
    sourceRidBytes > ZLINK_MAX_ROUTING_ID_BYTES ||
    sourceRid.includes('\0')
  ) {
    throw new TypeError(
      `Creation terminal source node RID must contain 1..${ZLINK_MAX_ROUTING_ID_BYTES} UTF-8 bytes without NUL.`
    );
  }
  if (
    operation.sourceNodeGeneration < 1n ||
    operation.sourceNodeGeneration > MAX_U64 ||
    operation.operationId.high < 0n ||
    operation.operationId.high > MAX_U64 ||
    operation.operationId.low < 0n ||
    operation.operationId.low > MAX_U64 ||
    (operation.operationId.high === 0n && operation.operationId.low === 0n)
  ) {
    throw new RangeError('Creation terminal source generation and operation ID are invalid.');
  }
}

function validateTerminalForMutation(
  publication: ZLinkCreationTerminalPublication | undefined,
  storeNow: Date
): ZLinkCreationTerminalRecord | undefined {
  if (publication === undefined) return undefined;
  validateCreationOperation(publication.operation);
  if (publication.terminalEnvelope.byteLength > CREATION_TERMINAL_ENVELOPE_MAX_BYTES) {
    throw new RangeError(
      `Creation terminal envelope must not exceed ${CREATION_TERMINAL_ENVELOPE_MAX_BYTES / (1024 * 1024)} MiB.`
    );
  }
  const deadlineMs = publication.operationDeadline.getTime();
  const expiresAtMs = deadlineMs + CREATION_TERMINAL_RETENTION_MS;
  if (
    !Number.isSafeInteger(deadlineMs) ||
    !Number.isSafeInteger(expiresAtMs) ||
    expiresAtMs <= storeNow.getTime()
  ) {
    throw new RangeError(
      'Creation terminal expiry must be the live operation deadline plus five minutes.'
    );
  }
  return {
    operation: copyCreationOperation(publication.operation),
    terminalEnvelope: Buffer.from(publication.terminalEnvelope),
    expiresAt: new Date(expiresAtMs),
    storeNow: new Date(storeNow.getTime())
  };
}

function creationOperationKey(operation: ZLinkCreationOperationIdentity): string {
  return creationTerminalPreimage(operation);
}

function copyCreationOperation(
  operation: ZLinkCreationOperationIdentity
): ZLinkCreationOperationIdentity {
  return {
    sourceNodeRid: operation.sourceNodeRid,
    sourceNodeGeneration: operation.sourceNodeGeneration,
    operationId: {
      high: operation.operationId.high,
      low: operation.operationId.low
    }
  };
}

function copyTerminalRecord(record: ZLinkCreationTerminalRecord): ZLinkCreationTerminalRecord {
  return {
    ...record,
    operation: copyCreationOperation(record.operation),
    terminalEnvelope: Buffer.from(record.terminalEnvelope),
    expiresAt: new Date(record.expiresAt),
    storeNow: new Date(record.storeNow)
  };
}

function validateAggregateRequest(request: ZLinkAggregatePrepareRequest): void {
  requireText(request.aggregateId.value, 'aggregate ID');
  if (request.aggregateGeneration < 1n || request.participants.length < 1) {
    throw new RangeError('Aggregate generation and participant count are invalid.');
  }
  validateCapacityVector(request.capacity);
  for (const participant of request.participants) {
    if (participant.relocation !== undefined)
      encodeAuthorityAggregate(undefined, participant.relocation);
  }
  const keys = request.participants.map((participant) => participant.authorityKey.value);
  const sorted = [...keys].sort();
  if (new Set(keys).size !== keys.length || keys.some((key, index) => key !== sorted[index])) {
    throw new TypeError('Aggregate participants must be unique and canonically sorted.');
  }
}

function validateCapacityVector(value: ZLinkCapacityVector): void {
  const counts = [value.actors, value.spots, value.spotType?.count ?? 0];
  if (
    counts.some((count) => !Number.isInteger(count) || count < 0 || count > 0x7fff_ffff) ||
    counts.every((count) => count === 0) ||
    (value.spotType !== undefined && value.spotType.count === 0)
  ) {
    throw new RangeError('Placement capacity vector is invalid.');
  }
}

function aggregateTargetAllocation(
  request: ZLinkAggregatePrepareRequest
): ZLinkPlacementAllocation {
  return {
    state: 'active',
    objectKind: request.capacity.spotType?.objectKind ?? 'actor',
    stableType: request.capacity.spotType?.stableType ?? '',
    descriptor: { ...request.targetDescriptor },
    descriptorLifecycleGeneration: request.targetDescriptorLifecycleGeneration,
    capacity: cloneCapacity(request.capacity)
  };
}

function addCapacity(left: ZLinkCapacityVector, right: ZLinkCapacityVector): ZLinkCapacityVector {
  let spotType = left.spotType;
  if (right.spotType !== undefined) {
    if (
      spotType !== undefined &&
      (spotType.objectKind !== right.spotType.objectKind ||
        spotType.stableType !== right.spotType.stableType)
    ) {
      throw new TypeError('Aggregate capacity contains more than one Spot type.');
    }
    spotType = {
      ...right.spotType,
      count: (spotType?.count ?? 0) + right.spotType.count
    };
  }
  return {
    actors: left.actors + right.actors,
    spots: left.spots + right.spots,
    ...(spotType === undefined ? {} : { spotType })
  };
}

function cloneAllocation(allocation: ZLinkPlacementAllocation): ZLinkPlacementAllocation {
  return {
    ...allocation,
    descriptor: { ...allocation.descriptor },
    capacity: cloneCapacity(allocation.capacity)
  };
}

function creationTarget(request: ZLinkObjectReserveRequest): CreationTarget {
  return {
    descriptor: { meshName: request.target.meshName, rid: request.target.nodeRid },
    lifecycleGeneration: request.target.nodeLifecycleGeneration,
    owner: { ...request.target.owner }
  };
}

function sameCreationTarget(
  target: CreationTarget,
  actual: ZLinkObjectCommitRequest['target']
): boolean {
  return (
    target.descriptor.meshName === actual.meshName &&
    routingIdsEqual(target.descriptor.rid, actual.nodeRid) &&
    target.lifecycleGeneration === actual.nodeLifecycleGeneration &&
    sameOwner(target.owner, actual.owner)
  );
}

function sameOwner(left: ZLinkLocationOwnerToken, right: ZLinkLocationOwnerToken): boolean {
  return left.ownerId === right.ownerId && left.leaseGeneration === right.leaseGeneration;
}

function sameDescriptor(
  left: ZLinkMeshNodeDescriptorKey,
  right: ZLinkMeshNodeDescriptorKey
): boolean {
  return left.meshName === right.meshName && routingIdsEqual(left.rid, right.rid);
}

function cloneCapacity(value: ZLinkCapacityVector): ZLinkCapacityVector {
  return {
    actors: value.actors,
    spots: value.spots,
    ...(value.spotType === undefined ? {} : { spotType: { ...value.spotType } })
  };
}

function sameCapacity(left: ZLinkCapacityVector, right: ZLinkCapacityVector): boolean {
  return (
    left.actors === right.actors &&
    left.spots === right.spots &&
    left.spotType?.objectKind === right.spotType?.objectKind &&
    left.spotType?.stableType === right.spotType?.stableType &&
    left.spotType?.count === right.spotType?.count
  );
}

function creationKey(key: ZLinkObjectReserveRequest['key']): string {
  return encodeAuthorityKey(key.kind, key.globalId).value;
}

function authorityKey(value: string): ZLinkAuthorityKey {
  return { value } as ZLinkAuthorityKey;
}

function version(value: bigint): ZLinkAuthorityStoreVersion {
  return { value: value.toString() } as ZLinkAuthorityStoreVersion;
}

function scanCursor(revision: bigint, offset: number, prefix: string): ZLinkAuthorityScanCursor {
  const encoded = Buffer.from(
    JSON.stringify({
      revision: revision.toString(),
      offset,
      prefix
    })
  ).toString('base64url');
  const factory = requireScanCursorFactory();
  return factory(encoded);
}

function requireScanCursorFactory(): (encoded: string) => ZLinkAuthorityScanCursor {
  // Imported as a type to keep the provider contract free of runtime cycles.
  return (encoded) => ({ encoded }) as ZLinkAuthorityScanCursor;
}

function decodeCursor(encoded: string): { revision: bigint; offset: number; prefix: string } {
  try {
    const value = JSON.parse(Buffer.from(encoded, 'base64url').toString('utf8')) as {
      readonly revision: string;
      readonly offset: number;
      readonly prefix: string;
    };
    if (!Number.isInteger(value.offset) || value.offset < 0 || typeof value.prefix !== 'string') {
      throw new Error();
    }
    return { revision: BigInt(value.revision), offset: value.offset, prefix: value.prefix };
  } catch {
    throw new TypeError('Authority scan cursor is invalid.');
  }
}

function aggregateRecordKey(id: string, generation: bigint): string {
  return `${id}\0${generation}`;
}

function sameAggregateRequest(
  left: ZLinkAggregatePrepareRequest,
  right: ZLinkAggregatePrepareRequest
): boolean {
  if (
    left.aggregateId.value !== right.aggregateId.value ||
    left.aggregateGeneration !== right.aggregateGeneration ||
    left.representativeAuthorityKey?.value !== right.representativeAuthorityKey?.value ||
    !sameOwner(left.targetOwner, right.targetOwner) ||
    left.sealedInventoryDigest !== right.sealedInventoryDigest ||
    left.participants.length !== right.participants.length ||
    !sameDescriptor(left.targetDescriptor, right.targetDescriptor) ||
    left.targetDescriptorLifecycleGeneration !== right.targetDescriptorLifecycleGeneration ||
    !sameCapacity(left.capacity, right.capacity)
  ) {
    return false;
  }
  return left.participants.every((participant, index) => {
    const other = right.participants[index]!;
    return (
      participant.authorityKey.value === other.authorityKey.value &&
      (participant.authorityKey.value === left.representativeAuthorityKey?.value ||
        participant.expectedStoreVersion.value === other.expectedStoreVersion.value) &&
      participant.ownerTransition === other.ownerTransition &&
      (isDeepStrictEqual(participant.relocation, other.relocation) ||
        replaceAuthorityRelocationAttempt(participant.relocation, other.relocation) !==
          undefined) &&
      Buffer.from(participant.authorityPayload).equals(Buffer.from(other.authorityPayload)) &&
      Buffer.from(participant.membershipMutation).equals(Buffer.from(other.membershipMutation))
    );
  });
}

function cloneAggregateRequest(
  request: ZLinkAggregatePrepareRequest
): ZLinkAggregatePrepareRequest {
  return {
    ...request,
    aggregateId: { ...request.aggregateId },
    targetOwner: { ...request.targetOwner },
    targetDescriptor: { ...request.targetDescriptor },
    capacity: cloneCapacity(request.capacity),
    participants: request.participants.map((participant) => ({
      ...participant,
      authorityKey: { ...participant.authorityKey },
      expectedStoreVersion: { ...participant.expectedStoreVersion },
      relocation:
        participant.relocation === undefined ? undefined : structuredClone(participant.relocation),
      authorityPayload: Buffer.from(participant.authorityPayload),
      membershipMutation: Buffer.from(participant.membershipMutation)
    }))
  };
}

function requireText(value: string, name: string): string {
  if (value.length === 0 || value.includes('\0')) {
    throw new TypeError(`${name} must be non-empty text without NUL.`);
  }
  return value;
}
