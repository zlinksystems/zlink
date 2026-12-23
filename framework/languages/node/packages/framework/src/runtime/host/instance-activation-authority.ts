import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { createHash } from 'node:crypto';
import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import type {
  ZLinkLocationOwnerToken,
  ZLinkBlobReference,
  ZLinkRelocationStore
} from '../../contracts/Locations';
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
  type ServiceInstanceAuthorityReserve,
  type ServicePendingInstanceActivation
} from '../foundation/service-stateful-runtime';
import type { ServiceSpotState } from '../foundation/service-stateful-registry';
import type {
  ServiceInstanceActivationTarget,
  ServiceInstanceRouteFence
} from '../foundation/service-stateful-wire-codec';
import { routingIdsEqual } from '../routing-id';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import type { ZLinkLocationLifecycle } from '../locations/lifecycle';
import { sameAuthorityContent } from '../locations/lifecycle-runtime';
import { isIndeterminateLocationStoreFailure } from '../locations/location-store-failure';
import { putNewRelocationBlob, relocationBlobReference } from '../locations/relocation-blob';

import {
  encodeInstanceActivationRecoveryEnvelope,
  decodeInstanceActivationRecoveryEnvelope,
  type ServiceInstanceActivationRecoveryEnvelope
} from '../foundation/service-instance-activation-recovery-codec';
import type { ServiceMetadataWire } from '../foundation/service-metadata-codec';

const CREATION_REQUEST_RETENTION_MS = 24 * 60 * 60 * 1_000;

interface PendingReservation {
  readonly reservationId: string;
  readonly creating: ZLinkAuthoritySnapshot;
  readonly owner: ZLinkLocationOwnerToken;
  readonly requestReference: ZLinkBlobReference;
  readonly requestSha256: Buffer;
  readonly requestEncodedSize: number;
}

export interface ZLinkInstanceActivationAuthorityOptions {
  readonly store: ZLinkObjectCreationStore & ZLinkAuthorityStore;
  readonly relocationStore?: ZLinkRelocationStore;
  readonly meshName: string;
  readonly owner: () => ZLinkLocationOwnerToken | undefined;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly onReady?: (
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence,
    authority: ZLinkAuthoritySnapshot
  ) => void;
  readonly writeAuthority?: ZLinkLocationLifecycle['writeAuthority'];
  readonly readBackAuthority?: ZLinkLocationLifecycle['readBackAuthority'];
}

/**
 * Location runtime §6.1: deletes the first message that a released Instance Spot record kept, once
 * the Store says that this incarnation is gone. Nobody waits for it, because a request and the
 * lease renewal start it: a message that stays ends with its retention.
 */
export function deleteReleasedMessage(
  store: Pick<ZLinkAuthorityStore, 'readAuthority'>,
  relocationStore: ZLinkRelocationStore | undefined,
  key: ZLinkAuthorityKey,
  released: ZLinkAuthoritySnapshot
): void {
  const reference = storedMessageReference(released);
  if (reference === undefined || relocationStore === undefined) return;
  void (async () => {
    const current = await store.readAuthority(key);
    if (current.kind === 'snapshot' && current.objectGeneration === released.objectGeneration)
      return;
    await relocationStore.delete(relocationBlobReference(reference));
  })().catch(() => undefined);
}

function storedMessageReference(authority: ZLinkAuthoritySnapshot): string | undefined {
  if (authority.allocation.objectKind !== 'instance_spot') return undefined;
  return (
    authority.pendingCreation?.requestContentReference ??
    decodeServiceInstanceAuthorityPayload(authority.payload)?.activationRecovery?.reference
  );
}

export class ZLinkInstanceActivationAuthority implements ServiceAsyncInstanceActivationAuthority {
  private readonly pending = new Map<string, PendingReservation>();

  constructor(private readonly options: ZLinkInstanceActivationAuthorityOptions) {}

  async read(
    target: ServiceInstanceActivationTarget,
    instanceIntent?: true,
    activation?: ServiceInstanceActivationRecoveryEnvelope,
    acceptsLocal?: (route: ServiceInstanceRouteFence) => boolean
  ): Promise<ServiceInstanceAuthorityRead> {
    const key = authorityKey(target.targetSpotId);
    const current = await this.options.store.readAuthority(key);
    if (current.kind !== 'snapshot') return { kind: 'missing' };
    const ready = readInstanceAuthorityPayload(current);
    const resolved = readyRead(current, target, ready);
    const owner = this.options.owner();
    // §6.1: a record of an ended token is released. No message joins its activation, and nobody
    // handles the message that it stored.
    const ownsRecord =
      owner !== undefined &&
      current.ownerId === owner.ownerId &&
      current.ownerLeaseGeneration === owner.leaseGeneration;
    if (
      ownsRecord &&
      ready?.state === 'ready' &&
      resolved.kind === 'ready' &&
      acceptsLocal?.(resolved.route) === true
    ) {
      return resolved;
    }
    if (
      ownsRecord &&
      activation !== undefined &&
      current.allocation.objectKind === 'instance_spot' &&
      routingIdsEqual(current.allocation.descriptor.rid, target.targetNodeRid) &&
      current.allocation.descriptorLifecycleGeneration === target.targetNodeGeneration
    ) {
      const reference = storedMessageReference(current);
      if (reference !== undefined) {
        const root = await this.options.relocationStore?.read(relocationBlobReference(reference));
        if (root?.kind !== 'found') {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost,
            'Stored Instance activation is missing.'
          );
        }
        const stored = decodeInstanceActivationRecoveryEnvelope(root.bytes);
        if (
          stored.operation.high === activation.operation.high &&
          stored.operation.low === activation.operation.low &&
          (stored.targetMeshName !== activation.targetMeshName ||
            stored.target.stableType !== target.stableType ||
            stored.target.descriptorVersion !== target.descriptorVersion ||
            stored.deadlineUnixMs !== activation.deadlineUnixMs ||
            !sameActivationMetadata(stored.metadataFrame, activation.metadataFrame))
        ) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ProtocolError,
            'Instance route does not match the stored activation.'
          );
        }
      }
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
      if (released === true) {
        deleteReleasedMessage(this.options.store, this.options.relocationStore, key, current);
        return { kind: 'missing' };
      }
      const refreshed = await this.options.store.readAuthority(key);
      return refreshed.kind === 'snapshot'
        ? readyRead(refreshed, target, readInstanceAuthorityPayload(refreshed))
        : { kind: 'missing' };
    }
    return resolved;
  }

  async reserve(
    activation: Omit<ServiceInstanceActivationRecoveryEnvelope, 'targetMeshName'>,
    signal?: AbortSignal
  ): Promise<ServiceInstanceAuthorityReserve> {
    const target = activation.target;
    const owner = this.requireOwner();
    const requestBytes = encodeInstanceActivationRecoveryEnvelope({
      ...activation,
      targetMeshName: this.options.meshName
    });
    if (requestBytes.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
      throw new RangeError('Encoded Instance activation request exceeds 1 MiB.');
    }
    const relocationStore = this.options.relocationStore;
    if (relocationStore === undefined) {
      throw new Error('Instance activation requires a Relocation Store.');
    }
    const requestHash = createHash('sha256').update(requestBytes).digest();
    const stored = await putNewRelocationBlob(
      relocationStore,
      requestBytes,
      CREATION_REQUEST_RETENTION_MS,
      signal
    );
    const storedRead = await relocationStore.read(stored.reference, signal);
    if (
      stored.reference.value.length === 0 ||
      stored.expiresAt.getTime() <= stored.storeNow.getTime() ||
      storedRead.kind !== 'found' ||
      Buffer.compare(storedRead.bytes, requestBytes) !== 0
    ) {
      this.deleteOrphan(stored.reference);
      throw new Error('Relocation Store returned an invalid creation request receipt.');
    }
    // The callback changes it, which control flow analysis does not see.
    let reserving = false as boolean;
    let reserved: Awaited<ReturnType<ZLinkObjectCreationStore['reserve']>>;
    try {
      reserved = await this.options.store.reserve(
        {
          key: { kind: 'instance_spot', globalId: target.targetSpotId },
          intent: {
            stableType: target.stableType,
            requestContentReference: stored.reference.value,
            requestSha256: requestHash,
            requestEncodedSize: BigInt(requestBytes.byteLength)
          },
          target: {
            meshName: this.options.meshName,
            nodeRid: target.targetNodeRid,
            nodeLifecycleGeneration: target.targetNodeGeneration,
            owner
          },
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
            spotType: {
              objectKind: 'instance_spot',
              stableType: target.stableType,
              count: 1
            }
          },
          onReserving: () => {
            reserving = true;
          }
        },
        undefined,
        activation.deadlineUnixMs
      );
    } catch (error) {
      // §10: once the write was sent, the Store is read again instead of guessing. The reference is
      // this call's own, so a record that carries it is the reservation of this call. While no
      // record is there, the write may still arrive: retention owns the message then.
      const current = reserving
        ? await this.options.store
            .readAuthority(authorityKey(target.targetSpotId))
            .catch(() => undefined)
        : undefined;
      const made = current?.kind === 'snapshot' ? current : undefined;
      const named = made !== undefined && storedMessageReference(made) === stored.reference.value;
      if (!named || made.pendingCreation === undefined) {
        if (!reserving || (made !== undefined && !named)) this.deleteOrphan(stored.reference);
        throw error;
      }
      reserved = {
        kind: 'reserved',
        reservationId: made.pendingCreation.reservationId,
        creating: made
      };
    }
    if (reserved.kind !== 'reserved') {
      const conflictReason =
        reserved.kind === 'alreadyExists'
          ? 'already_exists'
          : reserved.kind === 'conflict' &&
              reserved.current.kind === 'snapshot' &&
              reserved.current.allocation.objectKind === 'instance_spot' &&
              reserved.current.allocation.stableType === target.stableType &&
              reserved.current.allocation.state === 'reserved'
            ? 'activation_in_progress'
            : reserved.kind;
      this.options.metrics?.recordInstanceSpotClaimConflict(
        this.options.meshName,
        target.stableType,
        conflictReason
      );
      this.deleteOrphan(stored.reference);
      if (reserved.kind === 'typeMismatch') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
          `Instance activation reservation failed: ${reserved.kind}.`
        );
      }
      if (reserved.kind === 'placementCapacityExhausted') {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
          `Instance Spot placement capacity is exhausted for '${String(target.targetSpotId)}'.`
        );
      }
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Instance activation reservation failed: ${reserved.kind}.`
      );
    }
    const reservation: ServiceInstanceActivationReservation = {
      attempt: reserved.creating.objectGeneration,
      authorityOwnerGeneration: reserved.creating.authorityOwnerGeneration,
      token: reserved.reservationId
    };
    this.pending.set(reservation.token, {
      reservationId: reserved.reservationId,
      creating: reserved.creating,
      owner,
      requestReference: stored.reference,
      requestSha256: requestHash,
      requestEncodedSize: requestBytes.byteLength
    });
    return { kind: 'reserved', reservation };
  }

  async resume(
    target: ServiceInstanceActivationTarget,
    pending: ServicePendingInstanceActivation
  ): Promise<ServiceInstanceActivationReservation> {
    const current = await this.options.store.readAuthority(authorityKey(target.targetSpotId));
    const projection = current.kind === 'snapshot' ? current.pendingCreation : undefined;
    if (
      current.kind !== 'snapshot' ||
      current.allocation.state !== 'reserved' ||
      current.allocation.objectKind !== 'instance_spot' ||
      current.allocation.stableType !== target.stableType ||
      current.storeVersion.value !== pending.storeVersion ||
      current.objectGeneration !== pending.objectGeneration ||
      current.authorityOwnerGeneration !== pending.authorityOwnerGeneration ||
      current.ownerId !== pending.ownerId ||
      current.ownerLeaseGeneration !== pending.ownerLeaseGeneration ||
      current.allocation.descriptor.meshName !== pending.meshName ||
      !routingIdsEqual(current.allocation.descriptor.rid, pending.nodeRid) ||
      current.allocation.descriptorLifecycleGeneration !== pending.nodeGeneration ||
      projection?.reservationId !== pending.reservationId ||
      projection.requestContentReference !== pending.requestReference ||
      projection.requestEncodedSize !== pending.requestEncodedSize ||
      !Buffer.from(projection.requestSha256).equals(Buffer.from(pending.requestSha256))
    ) {
      throw new Error('Pending Instance activation recovery fence is stale.');
    }
    const reservation = {
      attempt: current.objectGeneration,
      authorityOwnerGeneration: current.authorityOwnerGeneration,
      token: projection.reservationId
    };
    this.pending.set(reservation.token, {
      reservationId: projection.reservationId,
      creating: current,
      owner: {
        ownerId: current.ownerId,
        leaseGeneration: current.ownerLeaseGeneration
      },
      requestReference: relocationBlobReference(projection.requestContentReference),
      requestSha256: Buffer.from(projection.requestSha256),
      requestEncodedSize: Number(projection.requestEncodedSize)
    });
    return reservation;
  }

  async commit(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation,
    spot: ServiceSpotState,
    deadlineUnixMs?: bigint
  ): Promise<{ readonly kind: 'committed' | 'lost'; readonly route: ServiceInstanceRouteFence }> {
    const pending = this.requirePending(reservation);
    requireCommitIdentity(target, reservation, pending.creating, spot, this.options.meshName);
    let result;
    try {
      result = await this.options.store.commit(
        {
          key: { kind: 'instance_spot', globalId: target.targetSpotId },
          reservationId: pending.reservationId,
          expectedStoreVersion: pending.creating.storeVersion.value,
          target: {
            meshName: this.options.meshName,
            nodeRid: target.targetNodeRid,
            nodeLifecycleGeneration: target.targetNodeGeneration,
            owner: pending.owner
          },
          readyPayload: encodeServiceInstanceAuthorityPayload({
            state: 'ready',
            stableType: spot.stableType,
            spotId: spot.ref.spotId,
            ownerId: pending.owner.ownerId,
            ownerLeaseGeneration: pending.owner.leaseGeneration,
            ownerMeshName: this.options.meshName,
            ownerNodeRid: target.targetNodeRid,
            ownerNodeGeneration: target.targetNodeGeneration,
            activationRecovery: {
              reference: pending.requestReference.value,
              sha256: pending.requestSha256,
              encodedSize: pending.requestEncodedSize,
              inboxSequence: 1n,
              replayCursor: 0n
            }
          })
        },
        undefined,
        deadlineUnixMs
      );
    } catch (error) {
      if (error instanceof ZLinkFrameworkException) throw error;
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestFailed,
        'Instance Spot Ready commit Store operation failed.',
        false,
        error
      );
    }
    if (result.kind === 'committed' || result.kind === 'alreadyCommitted') {
      this.pending.delete(reservation.token);
      const route = routeFromSnapshot(result.ready);
      this.options.onReady?.(target, route, result.ready);
      return { kind: 'committed', route };
    }
    const current = await this.options.store.readAuthority(authorityKey(target.targetSpotId));
    if (current.kind === 'snapshot') {
      const ready = readyRead(current, target, readInstanceAuthorityPayload(current));
      if (ready.kind === 'ready') {
        this.pending.delete(reservation.token);
        return { kind: 'lost', route: ready.route };
      }
    }
    throw new Error(`Instance activation commit failed: ${result.kind}.`);
  }

  async complete(
    target: ServiceInstanceActivationTarget,
    route: ServiceInstanceRouteFence
  ): Promise<ServiceInstanceRouteFence> {
    const key = authorityKey(target.targetSpotId);
    const current = await this.options.store.readAuthority(key);
    if (current.kind !== 'snapshot') {
      throw new Error('Instance activation authority disappeared before inbox release.');
    }
    const decoded = decodeServiceReadySpotAuthority(current.payload);
    if (
      decoded?.kind !== 'instance_spot' ||
      decoded.spotId !== target.targetSpotId ||
      decoded.stableType !== target.stableType ||
      current.allocation.state !== 'active' ||
      current.objectGeneration !== route.objectGeneration ||
      current.authorityOwnerGeneration !== route.authorityOwnerGeneration ||
      current.ownerId !== route.ownerId ||
      current.ownerLeaseGeneration !== route.leaseGeneration ||
      current.allocation.descriptorLifecycleGeneration !== route.targetNodeGeneration ||
      !routingIdsEqual(current.allocation.descriptor.rid, route.targetNodeRid)
    ) {
      throw new Error('Instance activation authority changed before inbox release.');
    }
    const recovery = decoded.activationRecovery;
    if (recovery === undefined) return routeFromSnapshot(current, decoded.spotId);
    let completed = current;
    if (recovery.replayCursor < recovery.inboxSequence) {
      completed = await this.writeFirstTerminal(
        key,
        current,
        encodeServiceInstanceAuthorityPayload({
          state: 'ready',
          stableType: decoded.stableType,
          spotId: decoded.spotId,
          ownerId: decoded.ownerId,
          ownerLeaseGeneration: decoded.ownerLeaseGeneration,
          ownerMeshName: decoded.ownerMeshName,
          ownerNodeRid: decoded.ownerNodeRid,
          ownerNodeGeneration: decoded.ownerNodeGeneration,
          activationRecovery: {
            ...recovery,
            replayCursor: recovery.inboxSequence
          }
        }),
        'terminal completion record'
      );
    }
    const completedPayload = decodeServiceReadySpotAuthority(completed.payload);
    const completedRecovery = completedPayload?.activationRecovery;
    if (
      completedPayload?.kind !== 'instance_spot' ||
      completedRecovery === undefined ||
      completedRecovery.replayCursor !== completedRecovery.inboxSequence
    ) {
      throw new Error('Instance activation terminal completion was not durably recorded.');
    }
    const released = await this.writeFirstTerminal(
      key,
      completed,
      encodeServiceInstanceAuthorityPayload({
        state: 'ready',
        stableType: completedPayload.stableType,
        spotId: completedPayload.spotId,
        ownerId: completedPayload.ownerId,
        ownerLeaseGeneration: completedPayload.ownerLeaseGeneration,
        ownerMeshName: completedPayload.ownerMeshName,
        ownerNodeRid: completedPayload.ownerNodeRid,
        ownerNodeGeneration: completedPayload.ownerNodeGeneration
      }),
      'inbox release'
    );
    this.deleteOrphan(relocationBlobReference(recovery.reference));
    return routeFromSnapshot(released);
  }

  /** Records the end of the first message. A lost reply is settled by what the Store holds (§10). */
  private async writeFirstTerminal(
    key: ZLinkAuthorityKey,
    current: ZLinkAuthoritySnapshot,
    payload: Uint8Array,
    record: string
  ): Promise<ZLinkAuthoritySnapshot> {
    let result;
    try {
      result = await this.writeOwnedAuthority(key, current.storeVersion, {
        kind: 'put',
        generationTransition: 'preserve',
        payload
      });
    } catch (error) {
      if (!isIndeterminateLocationStoreFailure(error)) throw error;
      const held = await (this.options.readBackAuthority?.(key) ??
        this.options.store.readAuthority(key));
      if (held.kind !== 'snapshot' || !sameAuthorityContent(held, { ...current, payload }))
        throw error;
      return held;
    }
    if (result.kind !== 'stored')
      throw new Error(`Instance activation ${record} failed: ${result.kind}.`);
    return { ...result, kind: 'snapshot' };
  }

  async abort(
    target: ServiceInstanceActivationTarget,
    reservation: ServiceInstanceActivationReservation
  ): Promise<void> {
    const pending = this.pending.get(reservation.token);
    if (pending === undefined) return;
    const result = await this.options.store.abort({
      key: { kind: 'instance_spot', globalId: target.targetSpotId },
      reservationId: pending.reservationId,
      expectedStoreVersion: pending.creating.storeVersion.value,
      target: {
        meshName: this.options.meshName,
        nodeRid: target.targetNodeRid,
        nodeLifecycleGeneration: target.targetNodeGeneration,
        owner: pending.owner
      }
    });
    if (result.kind === 'aborted' || result.kind === 'alreadyAborted') {
      this.pending.delete(reservation.token);
      this.deleteOrphan(pending.requestReference);
    } else {
      throw new Error(`Instance activation abort failed: ${result.kind}.`);
    }
  }

  private writeOwnedAuthority(
    ...write: Parameters<ZLinkAuthorityStore['compareExchangeAuthority']>
  ): ReturnType<ZLinkAuthorityStore['compareExchangeAuthority']> {
    return (
      this.options.writeAuthority?.(...write) ??
      this.options.store.compareExchangeAuthority(...write)
    );
  }

  private requireOwner(): ZLinkLocationOwnerToken {
    const owner = this.options.owner();
    if (owner === undefined) throw new Error('Location owner lease is not ready.');
    return owner;
  }

  /** No authority names this message. Nobody waits for its deletion: what stays ends with retention. */
  private deleteOrphan(reference: ZLinkBlobReference): void {
    void (async () => this.options.relocationStore?.delete(reference))().catch(() => undefined);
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

function sameActivationMetadata(
  left: ServiceMetadataWire | undefined,
  right: ServiceMetadataWire | undefined
): boolean {
  const leftItems = left?.items ?? [];
  const rightItems = right?.items ?? [];
  const rightValues = new Map(rightItems.map(({ key, value }) => [key, value ?? '']));
  return (
    leftItems.length === rightItems.length &&
    leftItems.every(({ key, value }) => rightValues.get(key) === (value ?? ''))
  );
}
