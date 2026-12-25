import { randomUUID } from 'node:crypto';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot
} from '../locations/internal-location-contracts';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import {
  decodeServiceInstanceAuthorityPayload,
  decodeServiceReadySpotAuthority,
  decodeServiceClosingSpotAuthority,
  encodeServiceInstanceAuthorityPayload
} from '../foundation/service-authority-payload-codec';
import {
  instanceRouteFromAuthority,
  type ServiceAsyncInstanceActivationAuthority,
  type ServiceInstanceActivationReservation,
  type ServiceInstanceAuthorityRead,
  type ServiceInstanceAuthorityReserve
} from '../foundation/service-stateful-runtime';
import type { ServiceSpotState } from '../foundation/service-stateful-registry';
import type {
  ServiceInstanceActivationTarget,
  ServiceInstanceRouteFence
} from '../foundation/service-stateful-wire-codec';
import { macrotaskBoundary } from '../abort';
import { routingIdsEqual } from '../routing-id';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { isIndeterminateLocationStoreFailure } from '../locations/location-store-failure';

interface PendingReservation {
  readonly creating: ZLinkAuthoritySnapshot;
  readonly owner: ZLinkLocationOwnerToken;
}

/** A submitted reservation, or its deletion, whose result this process does not know. */
interface UnsettledReservation {
  readonly target: ServiceInstanceActivationTarget;
  readonly owner: ZLinkLocationOwnerToken;
  readonly deadlineUnixMs: bigint;
  /** The Store may still apply the reservation, so a missing record does not settle it. */
  readonly mayArrive: boolean;
}

export interface ZLinkInstanceActivationAuthorityOptions {
  readonly store: ZLinkObjectCreationStore & ZLinkAuthorityStore;
  readonly meshName: string;
  readonly owner: () => ZLinkLocationOwnerToken | undefined;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly onReady?: (
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence,
    authority: ZLinkAuthoritySnapshot
  ) => void;
}

export class ZLinkInstanceActivationAuthority implements ServiceAsyncInstanceActivationAuthority {
  private readonly pending = new Map<string, PendingReservation>();
  private readonly unsettled = new Map<string, UnsettledReservation>();
  private settling = false;

  constructor(private readonly options: ZLinkInstanceActivationAuthorityOptions) {}

  async read(
    target: ServiceInstanceActivationTarget,
    instanceIntent?: true,
    acceptsLocal?: (route: ServiceInstanceRouteFence) => boolean
  ): Promise<ServiceInstanceAuthorityRead> {
    const key = authorityKey(target.targetSpotId);
    const current = await this.options.store.readAuthority(key);
    if (current.kind !== 'snapshot') return { kind: 'missing' };
    const ready = readInstanceAuthorityPayload(current);
    const resolved = readyRead(current, target, ready);
    const owner = this.options.owner();
    // §6.1: a record of an ended token is released. No message joins its activation.
    if (
      owner !== undefined &&
      current.ownerId === owner.ownerId &&
      current.ownerLeaseGeneration === owner.leaseGeneration &&
      ready?.state === 'ready' &&
      resolved.kind === 'ready' &&
      acceptsLocal?.(resolved.route) === true
    ) {
      return resolved;
    }

    if (
      instanceIntent === true &&
      (current.allocation.state === 'reserved' || ready?.state === 'ready')
    ) {
      if (
        current.allocation.objectKind !== 'instance_spot' ||
        current.allocation.stableType !== target.stableType
      ) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
          'Instance activation type does not match the current authority.'
        );
      }
      const released = await this.options.store.releaseEndedReservation?.(
        key,
        current.storeVersion.value,
        undefined,
        {
          key: { kind: 'instance_spot', globalId: target.targetSpotId },
          intent: { stableType: target.stableType }
        }
      );
      if (released === true) return { kind: 'missing' };
      const refreshed = await this.options.store.readAuthority(key);
      return refreshed.kind === 'snapshot'
        ? readyRead(refreshed, target, readInstanceAuthorityPayload(refreshed))
        : { kind: 'missing' };
    }
    return resolved;
  }

  async reserve(
    target: ServiceInstanceActivationTarget,
    deadlineUnixMs: bigint
  ): Promise<ServiceInstanceAuthorityReserve> {
    const owner = this.requireOwner();
    // §7.1: made before the first request, so that a record says whose reservation it is even
    // after the reply was lost. A request that is sent again uses the same value.
    const reservationId = randomUUID();
    let attempt = 0;
    let submittedAttempt = 0;
    let resultUnknown = false;
    const request: Parameters<ZLinkObjectCreationStore['reserve']>[0] = {
      key: { kind: 'instance_spot', globalId: target.targetSpotId },
      intent: { stableType: target.stableType },
      target: this.creationTarget(target, owner),
      creatingPayload: encodeServiceInstanceAuthorityPayload({
        state: 'coldActivating',
        stableType: target.stableType,
        spotId: target.targetSpotId,
        ownerId: owner.ownerId,
        ownerLeaseGeneration: owner.leaseGeneration,
        ownerMeshName: this.options.meshName,
        ownerNodeRid: target.targetNodeRid,
        ownerNodeGeneration: target.targetNodeGeneration
      }),
      capacity: {
        actors: 0,
        spots: 1,
        spotType: { objectKind: 'instance_spot', stableType: target.stableType, count: 1 }
      },
      reservationId,
      onReserving: () => {
        submittedAttempt = attempt;
        this.unsettled.set(reservationId, { target, owner, deadlineUnixMs, mayArrive: true });
      }
    };
    for (;;) {
      attempt++;
      let refused: Awaited<ReturnType<ZLinkObjectCreationStore['reserve']>> | undefined;
      let current: Awaited<ReturnType<ZLinkAuthorityStore['readAuthority']>> | undefined;
      try {
        const result = await this.options.store.reserve(request, undefined, deadlineUnixMs);
        if (result.kind === 'reserved') return this.reserved(owner, result.creating);
        refused = result;
        if ('current' in result) current = result.current;
      } catch (error) {
        if (submittedAttempt !== attempt || !isIndeterminateLocationStoreFailure(error)) {
          if (!resultUnknown) this.unsettled.delete(reservationId);
          throw error;
        }
        resultUnknown = true;
        // §10: the Store is read again instead of guessing.
        current = await this.options.store
          .readAuthority(authorityKey(target.targetSpotId))
          .catch(() => {
            throw error;
          });
      }
      if (current?.kind === 'snapshot') {
        if (current.pendingCreation?.reservationId === reservationId) {
          const reserved = this.reserved(owner, current);
          if (sameOwner(this.options.owner(), owner)) return reserved;
          await this.abort(target, reserved.reservation);
          throw activationReservationFailed('stale');
        }
        // Another record of this ID advanced the generation that the submitted write expects.
        resultUnknown = false;
        refused ??= { kind: 'conflict', current };
      }
      if (refused !== undefined) {
        if (!resultUnknown) this.unsettled.delete(reservationId);
        throw this.reservationRefused(target, refused);
      }
      await macrotaskBoundary();
    }
  }

  private reserved(
    owner: ZLinkLocationOwnerToken,
    creating: ZLinkAuthoritySnapshot
  ): ServiceInstanceAuthorityReserve {
    const token = creating.pendingCreation!.reservationId;
    this.unsettled.delete(token);
    this.pending.set(token, { creating, owner });
    return {
      kind: 'reserved',
      reservation: {
        attempt: creating.objectGeneration,
        authorityOwnerGeneration: creating.authorityOwnerGeneration,
        token
      }
    };
  }

  private reservationRefused(
    target: ServiceInstanceActivationTarget,
    refused: Awaited<ReturnType<ZLinkObjectCreationStore['reserve']>>
  ): Error {
    const conflictReason =
      refused.kind === 'alreadyExists'
        ? 'already_exists'
        : refused.kind === 'conflict' &&
            refused.current.kind === 'snapshot' &&
            refused.current.allocation.objectKind === 'instance_spot' &&
            refused.current.allocation.stableType === target.stableType &&
            refused.current.allocation.state === 'reserved'
          ? 'activation_in_progress'
          : refused.kind;
    this.options.metrics?.recordInstanceSpotClaimConflict(
      this.options.meshName,
      target.stableType,
      conflictReason
    );
    if (refused.kind === 'typeMismatch') {
      return createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
        `Instance activation reservation failed: ${refused.kind}.`
      );
    }
    if (refused.kind === 'placementCapacityExhausted') {
      return createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
        `Instance Spot placement capacity is exhausted for '${String(target.targetSpotId)}'.`
      );
    }
    return activationReservationFailed(refused.kind);
  }

  async commit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState
  ): Promise<{ readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence }> {
    const { creating, owner } = this.requirePending(reservation);
    requireCommitIdentity(target, reservation, creating, spot, this.options.meshName);
    let result: Awaited<ReturnType<ZLinkObjectCreationStore['commit']>>;
    try {
      result = await this.options.store.commit({
        key: { kind: 'instance_spot', globalId: target.targetSpotId },
        reservationId: reservation.token,
        expectedStoreVersion: creating.storeVersion.value,
        target: this.creationTarget(target, owner),
        readyPayload: encodeServiceInstanceAuthorityPayload({
          state: 'ready',
          stableType: spot.stableType,
          spotId: spot.ref.spotId,
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration,
          ownerMeshName: this.options.meshName,
          ownerNodeRid: target.targetNodeRid,
          ownerNodeGeneration: target.targetNodeGeneration
        })
      });
    } catch (error) {
      const failure =
        error instanceof ZLinkFrameworkException
          ? error
          : createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestFailed,
              'Instance Spot Ready commit Store operation failed.',
              false,
              error
            );
      return this.judgeCommit(target, reservation, failure);
    }
    return result.kind === 'committed' || result.kind === 'alreadyCommitted'
      ? this.committed(target, reservation, result.ready)
      : this.judgeCommit(
          target,
          reservation,
          new Error(`Instance activation commit failed: ${result.kind}.`)
        );
  }

  /** §10: the record decides a commit without a result. Only it can make this generation Ready. */
  private async judgeCommit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    failure: Error
  ): ReturnType<ServiceAsyncInstanceActivationAuthority['commit']> {
    const { creating, owner } = this.requirePending(reservation);
    const current = await this.options.store
      .readAuthority(authorityKey(target.targetSpotId))
      .catch(() => {
        throw failure;
      });
    if (current.kind !== 'snapshot') throw failure;
    const read = readyRead(current, target, readInstanceAuthorityPayload(current));
    if (read.kind !== 'ready') throw failure;
    if (
      current.objectGeneration === creating.objectGeneration &&
      current.authorityOwnerGeneration === creating.authorityOwnerGeneration &&
      current.ownerId === owner.ownerId &&
      current.ownerLeaseGeneration === owner.leaseGeneration
    ) {
      return this.committed(target, reservation, current);
    }
    this.pending.delete(reservation.token);
    return { kind: 'lost', route: read.route };
  }

  private committed(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    ready: ZLinkAuthoritySnapshot
  ): { readonly kind: 'committed'; readonly route: ServiceInstanceRouteFence } {
    this.pending.delete(reservation.token);
    const route = routeFromSnapshot(ready);
    this.options.onReady?.(target, route, ready);
    return { kind: 'committed', route };
  }

  /** Ends the reservation. A lease renewal reads it again unless this call deleted it. */
  async abort(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation
  ): Promise<void> {
    const pending = this.pending.get(reservation.token);
    if (pending === undefined) return;
    this.pending.delete(reservation.token);
    const deleted = await this.deleteReservation(
      target,
      pending.owner,
      reservation.token,
      pending.creating.storeVersion.value
    ).catch(() => false);
    if (!deleted) {
      this.unsettled.set(reservation.token, {
        target,
        owner: pending.owner,
        deadlineUnixMs: 0n,
        mayArrive: false
      });
    }
  }

  /**
   * §7.1: a write that was submitted before the operation deadline can be applied after it. Each
   * owner lease renewal reads those records again and deletes the reservations of this process.
   */
  settleReservations(): Promise<void> | undefined {
    if (this.unsettled.size === 0 || this.settling) return undefined;
    this.settling = true;
    return this.deleteUnsettledReservations().finally(() => {
      this.settling = false;
    });
  }

  private async deleteUnsettledReservations(): Promise<void> {
    let unreadable: unknown;
    for (const [reservationId, entry] of [...this.unsettled]) {
      // Its own request still judges it.
      if (entry.deadlineUnixMs > BigInt(Date.now())) continue;
      try {
        if (
          !sameOwner(this.options.owner(), entry.owner) ||
          (await this.deleteUnsettledReservation(reservationId, entry))
        ) {
          this.unsettled.delete(reservationId);
        }
      } catch (error) {
        // An unreadable record concerns only its own ID, so the other reservations still end.
        if (!isDataLost(error)) throw error;
        unreadable ??= error;
      }
    }
    if (unreadable !== undefined) throw unreadable;
  }

  /** Returns whether no submitted write can leave this reservation in the Store any more. */
  private async deleteUnsettledReservation(
    reservationId: string,
    { target, owner, mayArrive }: UnsettledReservation
  ): Promise<boolean> {
    const current = await this.options.store.readAuthority(authorityKey(target.targetSpotId));
    if (current.kind !== 'snapshot') return !mayArrive;
    // Another record of this ID advanced the generation that the submitted write expects.
    if (current.pendingCreation?.reservationId !== reservationId) return true;
    return this.deleteReservation(target, owner, reservationId, current.storeVersion.value);
  }

  private async deleteReservation(
    target: ServiceInstanceActivationTarget,
    owner: ZLinkLocationOwnerToken,
    reservationId: string,
    expectedStoreVersion: string
  ): Promise<boolean> {
    const result = await this.options.store.abort({
      key: { kind: 'instance_spot', globalId: target.targetSpotId },
      reservationId,
      expectedStoreVersion,
      target: this.creationTarget(target, owner)
    });
    return result.kind !== 'stale';
  }

  private creationTarget(
    target: ServiceInstanceActivationTarget,
    owner: ZLinkLocationOwnerToken
  ): Parameters<ZLinkObjectCreationStore['reserve']>[0]['target'] {
    return {
      meshName: this.options.meshName,
      nodeRid: target.targetNodeRid,
      nodeLifecycleGeneration: target.targetNodeGeneration,
      owner
    };
  }

  private requireOwner(): ZLinkLocationOwnerToken {
    const owner = this.options.owner();
    if (owner === undefined) throw new Error('Location owner lease is not ready.');
    return owner;
  }

  private requirePending(reservation: ServiceInstanceActivationReservation): PendingReservation {
    const pending = this.pending.get(reservation.token);
    if (pending === undefined || pending.creating.objectGeneration !== reservation.attempt) {
      throw new Error('Instance activation reservation is stale.');
    }
    return pending;
  }
}

function isDataLost(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost
  );
}

function readInstanceAuthorityPayload(
  snapshot: ZLinkAuthoritySnapshot
): ReturnType<typeof decodeServiceInstanceAuthorityPayload> {
  if (snapshot.allocation.objectKind !== 'instance_spot') return undefined;
  const decoded = decodeServiceInstanceAuthorityPayload(snapshot.payload);
  if (decoded === undefined) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'Stored Instance Spot authority payload is invalid.'
    );
  }
  return decoded;
}

function readyRead(
  snapshot: ZLinkAuthoritySnapshot,
  target: ServiceInstanceActivationTarget,
  decoded: ReturnType<typeof decodeServiceInstanceAuthorityPayload>
): ServiceInstanceAuthorityRead {
  if (
    decoded?.state === 'coldActivating' &&
    snapshot.allocation.objectKind === 'instance_spot' &&
    decoded.stableType === target.stableType &&
    decoded.spotId === target.targetSpotId &&
    decoded.ownerId === snapshot.ownerId &&
    decoded.ownerLeaseGeneration === snapshot.ownerLeaseGeneration &&
    decoded.ownerMeshName === snapshot.allocation.descriptor.meshName &&
    decoded.ownerNodeGeneration === snapshot.allocation.descriptorLifecycleGeneration &&
    routingIdsEqual(decoded.ownerNodeRid, snapshot.allocation.descriptor.rid) &&
    routingIdsEqual(target.targetNodeRid, snapshot.allocation.descriptor.rid) &&
    target.targetNodeGeneration === snapshot.allocation.descriptorLifecycleGeneration
  ) {
    return {
      kind: 'creating',
      objectGeneration: snapshot.objectGeneration,
      authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
      authority: snapshot
    };
  }
  if (
    decoded === undefined ||
    decoded.state === 'coldActivating' ||
    decoded.stableType !== target.stableType ||
    decoded.spotId !== target.targetSpotId ||
    snapshot.allocation.objectKind !== 'instance_spot' ||
    snapshot.allocation.state !== 'active' ||
    decoded.ownerId !== snapshot.ownerId ||
    decoded.ownerLeaseGeneration !== snapshot.ownerLeaseGeneration ||
    decoded.ownerMeshName !== snapshot.allocation.descriptor.meshName ||
    decoded.ownerNodeGeneration !== snapshot.allocation.descriptorLifecycleGeneration ||
    !routingIdsEqual(decoded.ownerNodeRid, snapshot.allocation.descriptor.rid) ||
    !routingIdsEqual(target.targetNodeRid, snapshot.allocation.descriptor.rid) ||
    target.targetNodeGeneration !== snapshot.allocation.descriptorLifecycleGeneration
  ) {
    return { kind: 'missing' };
  }
  return { kind: 'ready', route: routeFromSnapshot(snapshot, decoded.spotId), authority: snapshot };
}

function requireCommitIdentity(
  target: ServiceInstanceActivationTarget,
  reservation: ServiceInstanceActivationReservation,
  creating: ZLinkAuthoritySnapshot,
  spot: ServiceSpotState,
  meshName: string
): void {
  if (
    creating.allocation.state !== 'reserved' ||
    creating.allocation.objectKind !== 'instance_spot' ||
    creating.allocation.stableType !== target.stableType ||
    creating.objectGeneration !== reservation.attempt ||
    !routingIdsEqual(creating.allocation.descriptor.rid, target.targetNodeRid) ||
    creating.allocation.descriptor.meshName !== meshName ||
    creating.allocation.descriptorLifecycleGeneration !== target.targetNodeGeneration ||
    spot.kind !== 'instance' ||
    spot.stableType !== target.stableType ||
    spot.ref.spotId !== target.targetSpotId ||
    spot.ref.generation !== reservation.attempt ||
    spot.authorityOwnerGeneration !== creating.authorityOwnerGeneration
  ) {
    throw new Error('Instance activation Ready identity does not match its exact reservation.');
  }
}

function routeFromSnapshot(
  snapshot: ZLinkAuthoritySnapshot,
  spotId?: string
): ServiceInstanceRouteFence {
  if (spotId === undefined) {
    const decoded =
      decodeServiceReadySpotAuthority(snapshot.payload) ??
      decodeServiceClosingSpotAuthority(snapshot.payload);
    if (decoded?.kind !== 'instance_spot') {
      throw new Error('Instance authority is not Ready.');
    }
    spotId = decoded.spotId;
  }
  return instanceRouteFromAuthority(spotId, snapshot);
}

function authorityKey(spotId: string): ZLinkAuthorityKey {
  return encodeAuthorityKey('instance_spot', spotId);
}

function sameOwner(
  left: ZLinkLocationOwnerToken | undefined,
  right: ZLinkLocationOwnerToken
): boolean {
  return left?.ownerId === right.ownerId && left.leaseGeneration === right.leaseGeneration;
}

function activationReservationFailed(reason: string): ZLinkFrameworkException {
  return new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    `Instance activation reservation failed: ${reason}.`
  );
}
