import { randomUUID } from 'node:crypto';
import {
  createObjectOperationDeadline,
  DEFAULT_CREATION_CLEANUP_TIMEOUT_MS
} from './object-operation-deadline';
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
  InstanceMaterializationFailure,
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
import { routingIdsEqual } from '../routing-id';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import {
  ZLinkUnconfirmedReservationTracker,
  createTargetLeaseLostSignal,
  createTargetSettlementStopSignal,
  reserveTargetCreation,
  settleTargetCreationWithKey
} from '../locations/target-creation-settlement';

interface PendingReservation {
  readonly creating: ZLinkAuthoritySnapshot;
  readonly owner: ZLinkLocationOwnerToken;
}

/** Host relocation §14: a submitted Ready may settle after admission closes. */
export class InstanceReadyDrain {
  private readonly stop = new AbortController();
  private readonly pending = new Set<Promise<unknown>>();

  get signal(): AbortSignal {
    return this.stop.signal;
  }

  track<T>(attempt: Promise<T>): Promise<T> {
    this.pending.add(attempt);
    return attempt.finally(() => this.pending.delete(attempt));
  }

  async drain(): Promise<void> {
    while (this.pending.size > 0) await Promise.allSettled([...this.pending]);
  }

  expire(reason?: unknown): void {
    this.stop.abort(reason);
  }
}

export interface ZLinkInstanceActivationAuthorityOptions {
  readonly store: ZLinkObjectCreationStore & ZLinkAuthorityStore;
  readonly meshName: string;
  readonly ownerAdmissionOpen?: () => boolean;
  readonly owner: () => ZLinkLocationOwnerToken | undefined;
  readonly shutdownSignal?: AbortSignal;
  readonly readyDrain?: InstanceReadyDrain;
  readonly subscribeLeaseEnded?: (onEnded: () => void) => () => void;
  readonly tracker?: ZLinkUnconfirmedReservationTracker;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly onReady?: (
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence,
    authority: ZLinkAuthoritySnapshot
  ) => void;
}

export class ZLinkInstanceActivationAuthority implements ServiceAsyncInstanceActivationAuthority {
  private readonly pending = new Map<string, PendingReservation>();
  private readonly tracker: ZLinkUnconfirmedReservationTracker;

  constructor(private readonly options: ZLinkInstanceActivationAuthorityOptions) {
    this.tracker = options.tracker ?? new ZLinkUnconfirmedReservationTracker();
  }

  private requireOwnerAdmission(): void {
    if (this.options.ownerAdmissionOpen?.() === false) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.ShuttingDown,
        'Owner admission is closed.'
      );
    }
  }

  private requireActivationOpen(
    target: ServiceInstanceActivationTarget,
    current?: ZLinkAuthoritySnapshot,
    firstRequest = false
  ): void {
    if (this.options.shutdownSignal?.aborted !== true) return;
    if (current !== undefined) {
      if (
        current.allocation.objectKind !== 'instance_spot' ||
        current.allocation.stableType !== target.stableType
      ) {
        throw this.reservationRefused(target, { kind: 'typeMismatch', current });
      }
      const owner = this.options.owner();
      if (
        owner !== undefined &&
        (owner.ownerId !== current.ownerId ||
          owner.leaseGeneration !== current.ownerLeaseGeneration)
      ) {
        throw this.reservationRefused(target, { kind: 'conflict', current });
      }
    }
    if (current === undefined && firstRequest) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        'Instance Spot creation admission is closed.'
      );
    }
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ShuttingDown,
      'Runtime stopped during Instance activation.'
    );
  }

  async read(
    target: ServiceInstanceActivationTarget,
    instanceIntent?: true,
    acceptsLocal?: (route: ServiceInstanceRouteFence) => boolean,
    firstRequest?: boolean
  ): Promise<ServiceInstanceAuthorityRead> {
    this.requireOwnerAdmission();
    const key = authorityKey(target.targetSpotId);
    const current = await this.activationStoreCall(firstRequest, () =>
      this.options.store.readAuthority(key)
    );
    if (instanceIntent)
      this.requireActivationOpen(
        target,
        current.kind === 'snapshot' ? current : undefined,
        firstRequest
      );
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
      const released = await this.activationStoreCall(firstRequest, () =>
        this.options.store.releaseEndedReservation?.(key, current.storeVersion.value, undefined, {
          key: { kind: 'instance_spot', globalId: target.targetSpotId },
          intent: { stableType: target.stableType }
        })
      );
      if (released === true) return { kind: 'missing' };
      const refreshed = await this.activationStoreCall(firstRequest, () =>
        this.options.store.readAuthority(key)
      );
      this.requireActivationOpen(
        target,
        refreshed.kind === 'snapshot' ? refreshed : undefined,
        firstRequest
      );
      return refreshed.kind === 'snapshot'
        ? readyRead(refreshed, target, readInstanceAuthorityPayload(refreshed), true)
        : { kind: 'missing' };
    }
    return resolved;
  }

  private async activationStoreCall<T>(
    firstRequest: boolean | undefined,
    operation: () => Promise<T> | T
  ): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      if (
        firstRequest === true &&
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.Unavailable
      ) {
        throw new InstanceMaterializationFailure(error);
      }
      throw error;
    }
  }

  async reserve(
    target: ServiceInstanceActivationTarget,
    deadlineUnixMs: bigint,
    firstRequest?: boolean
  ): Promise<ServiceInstanceAuthorityReserve> {
    this.requireActivationOpen(target, undefined, firstRequest);
    this.requireOwnerAdmission();
    const owner = this.requireOwner();
    // §7.1: made before the first request, reused across retries, tracked by shared state machine.
    const reservationId = randomUUID();
    const result = await reserveTargetCreation({
      store: this.options.store,
      tracker: this.tracker,
      request: {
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
        reservationId
      },
      deadlineUnixMs,
      expired: () => BigInt(Date.now()) >= deadlineUnixMs,
      ownsLive: () => sameOwner(this.options.owner(), owner)
    });
    if (result.kind === 'reserved') {
      return this.reserved(owner, result.creating);
    }
    throw this.reservationRefused(target, result);
  }

  private reserved(
    owner: ZLinkLocationOwnerToken,
    creating: ZLinkAuthoritySnapshot
  ): ServiceInstanceAuthorityReserve {
    const token = creating.pendingCreation!.reservationId;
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
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Instance Spot placement capacity is exhausted for '${String(target.targetSpotId)}'.`
      );
    }
    if (refused.kind === 'conflict' || refused.kind === 'alreadyExists') {
      return createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        'Instance Spot authority changed before activation.'
      );
    }
    return activationReservationFailed(refused.kind);
  }

  async commit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState
  ): Promise<{ readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence }> {
    const drain = this.options.readyDrain;
    const write = this.commitReady(
      target,
      reservation,
      spot,
      drain?.signal ?? this.options.shutdownSignal
    );
    return drain === undefined ? write : drain.track(write);
  }

  private async commitReady(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState,
    stopSignal?: AbortSignal
  ): Promise<{ readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence }> {
    const { creating, owner } = this.requirePending(reservation);
    requireCommitIdentity(target, reservation, creating, spot, this.options.meshName);
    const readyPayload = encodeServiceInstanceAuthorityPayload({
      state: 'ready',
      stableType: spot.stableType,
      spotId: spot.ref.spotId,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      ownerMeshName: this.options.meshName,
      ownerNodeRid: target.targetNodeRid,
      ownerNodeGeneration: target.targetNodeGeneration
    });
    const key = authorityKey(target.targetSpotId);
    let failure: Error = new Error('Instance activation commit lost its reservation.');
    const readyWrite = { cancelled: false };
    const ownsLive = () => sameOwner(this.options.owner(), owner) && stopSignal?.aborted !== true;
    const stop = createTargetSettlementStopSignal(
      ownsLive,
      this.options.subscribeLeaseEnded,
      undefined,
      stopSignal
    );
    const settled = await settleTargetCreationWithKey({
      store: this.options.store,
      authorityKey: key,
      initialAuthority: creating,
      reservationId: reservation.token,
      operation: undefined,
      ownsLive,
      leaseLost: stop.signal,
      submit: async (current) => {
        try {
          const result = await this.options.store.commit(
            {
              key: { kind: 'instance_spot', globalId: target.targetSpotId },
              reservationId: reservation.token,
              expectedStoreVersion: current.storeVersion.value,
              target: this.creationTarget(target, owner),
              readyPayload
            },
            stopSignal
          );
          if (result.kind !== 'committed' && result.kind !== 'alreadyCommitted') {
            failure = new Error(`Instance activation commit failed: ${result.kind}.`);
          }
          return result;
        } catch (error) {
          readyWrite.cancelled = stopSignal?.aborted === true;
          failure =
            error instanceof ZLinkFrameworkException
              ? error
              : createInternalFrameworkException(
                  ZLinkFrameworkInternalErrorKind.RequestFailed,
                  'Instance Spot Ready commit Store operation failed.',
                  false,
                  error
                );
          throw error;
        }
      },
      isApplied: (result) => {
        if (result.kind === 'generationExhausted') throw failure;
        return result.kind === 'committed' || result.kind === 'alreadyCommitted';
      }
    }).finally(() => stop.dispose());
    if (settled.kind === 'applied') {
      const result = settled.value;
      if (result.kind === 'committed' || result.kind === 'alreadyCommitted') {
        return this.committed(target, reservation, result.ready);
      }
    }
    let observed = settled.kind === 'reservationEnded' ? settled.authority : undefined;
    if (readyWrite.cancelled && sameOwner(this.options.owner(), owner)) {
      observed = await this.readCancelledReady(key, owner);
    }
    if (observed?.kind !== 'snapshot' || !sameOwner(this.options.owner(), owner)) {
      throw failure;
    }
    const current = observed;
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
    this.tracker.finishReservation(reservation.token);
    return { kind: 'lost', route: read.route };
  }

  /** Shutdown cancels the write, but the Store may already have applied it (§10). */
  private async readCancelledReady(key: ZLinkAuthorityKey, owner: ZLinkLocationOwnerToken) {
    const lease = createTargetLeaseLostSignal(
      () => sameOwner(this.options.owner(), owner),
      this.options.subscribeLeaseEnded
    );
    const deadline = createObjectOperationDeadline(
      DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
      'Instance Spot activation',
      lease.signal
    );
    const { signal } = deadline;
    let onAbort: () => void = () => {};
    try {
      signal.throwIfAborted();
      // A provider may ignore cancellation. Stop waiting independently of the submitted read.
      const cancelled = new Promise<undefined>((resolve) => {
        onAbort = () => resolve(undefined);
        signal.addEventListener('abort', onAbort, { once: true });
      });
      return await Promise.race([this.options.store.readAuthority(key, signal), cancelled]);
    } catch {
      return undefined;
    } finally {
      signal.removeEventListener('abort', onAbort);
      deadline.close();
      lease.dispose();
    }
  }

  private committed(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    ready: ZLinkAuthoritySnapshot
  ): { readonly kind: 'committed'; readonly route: ServiceInstanceRouteFence } {
    this.pending.delete(reservation.token);
    // Rule 4: confirmed Ready is never cleaned up by a subsequent renewal.
    this.tracker.finishReservation(reservation.token);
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
    if (deleted) {
      this.tracker.finishReservation(reservation.token);
    } else {
      // The caller has now discarded the local instance. Only now may renewal free its ID.
      if (this.tracker.releaseUnconfirmedReservation(reservation.token)) return;
      this.tracker
        .track(
          { kind: 'instance_spot', globalId: target.targetSpotId },
          reservation.token,
          this.creationTarget(target, pending.owner)
        )
        .finishUnconfirmedCleanup();
    }
  }

  /**
   * §7.1: a write that was submitted before the operation deadline can be applied after it. Each
   * owner lease renewal reads those ended records again and deletes the reservations of this host.
   */
  settleReservations(): Promise<void> | undefined {
    return this.tracker.settleOnRenewal(this.options.store, this.options.owner);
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
  decoded: ReturnType<typeof decodeServiceInstanceAuthorityPayload>,
  includeRemoteReady = false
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
    (routingIdsEqual(target.targetNodeRid, snapshot.allocation.descriptor.rid)
      ? target.targetNodeGeneration !== snapshot.allocation.descriptorLifecycleGeneration
      : !includeRemoteReady)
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
