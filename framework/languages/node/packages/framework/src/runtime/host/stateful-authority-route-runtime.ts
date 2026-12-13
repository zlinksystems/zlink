import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { createHash } from 'node:crypto';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot,
  ZLinkAuthorityReadResult
} from '../../contracts/Locations/Authority';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import type { ZLinkRelocationStore } from '../../contracts/Locations/RelocationStore';
import { relocationBlobReference } from '../locations/relocation-blob';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import type { ServicePendingInstanceActivation } from '../foundation/service-stateful-runtime';
import type { ServiceInstanceRouteFence } from '../foundation/service-stateful-wire-codec';
import { routingIdsEqual } from '../routing-id';
import {
  decodeServiceInstanceAuthorityPayload,
  decodeServiceReadySpotAuthority,
  type ServiceActivationRecoveryState
} from '../foundation/service-authority-payload-codec';
import {
  decodeInstanceActivationRecoveryEnvelope,
  type ServiceInstanceActivationRecoveryEnvelope
} from '../foundation/service-instance-activation-recovery-codec';
import {
  ServiceRelocationAuthorityPayloadCodec,
  serviceRelocationAuthorityApplicationPayload
} from '../foundation/service-relocation-runtime';
import { decodeActorAuthorityIdentity } from '../actors';

interface StatefulAuthorityRouteSink {
  status(): ReturnType<ZLinkBackendMeshNode['status']>;
  recoverInstanceActivation(
    envelope: ServiceInstanceActivationRecoveryEnvelope,
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<boolean | void>;
  recoverPendingInstanceActivation(
    envelope: ServiceInstanceActivationRecoveryEnvelope,
    pending: ServicePendingInstanceActivation,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<boolean | void>;
  completeRecoveredInstanceActivation(
    target: ServiceInstanceActivationRecoveryEnvelope['target'],
    route: ServiceInstanceRouteFence,
    expectedCurrentRoute?: ServiceInstanceRouteFence | null
  ): Promise<ServiceInstanceRouteFence | undefined>;
}

interface InstanceActivationRecoveryRoute {
  readonly stableType: string;
  readonly meshName: string;
  readonly instanceRoute: ServiceInstanceRouteFence;
  readonly activationRecovery: ServiceActivationRecoveryState;
}

interface PendingInstanceActivationRecovery {
  readonly targetMeshName: string;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly stableType: string;
  readonly spotId: string;
  readonly pending: ServicePendingInstanceActivation;
}

interface CompleteAuthoritySnapshot {
  readonly routes: Map<string, InstanceActivationRecoveryRoute>;
  readonly pending: readonly PendingInstanceActivationRecovery[];
  readonly actors: readonly ZLinkAuthoritySnapshot[];
}

export interface ZLinkStatefulAuthorityRouteRuntimeOptions {
  readonly store: ZLinkAuthorityStore;
  readonly creationStore?: ZLinkObjectCreationStore;
  readonly relocationStore?: ZLinkRelocationStore;
  readonly meshNodes: ReadonlyMap<string, ZLinkBackendMeshNode>;
  readonly pageSize: number;
  readonly reportError: (error: unknown) => void;
  readonly recoverActor?: (
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ) => Promise<void>;
}

/** Restores durable activation work before the host admits application messages. */
export class ZLinkStatefulAuthorityRouteRuntime {
  constructor(private readonly options: ZLinkStatefulAuthorityRouteRuntimeOptions) {}

  async start(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    const snapshot = await this.readCompleteSnapshot(signal);
    if (snapshot === undefined) {
      throw new Error(
        'The initial authority recovery scan expired before a complete snapshot was read.'
      );
    }
    const current = snapshot.routes;

    for (const actor of snapshot.actors) {
      await this.recoverScannedAuthority(() => this.options.recoverActor?.(actor, signal));
    }

    // Instance activations need an Instance factory, which requires a Relocation Store. A node
    // without one has no activation to resume or release.
    if (this.options.relocationStore === undefined) return;

    for (const [meshName, node] of this.options.meshNodes) {
      const sink = asStatefulAuthorityRouteSink(node);
      if (sink === undefined) continue;

      const status = sink.status();
      for (const pending of snapshot.pending) {
        if (pending.targetMeshName !== meshName) continue;
        if (
          routingIdsEqual(status.routingId, pending.targetNodeRid) &&
          status.lifecycleGeneration === pending.targetNodeGeneration
        ) {
          await this.recoverScannedAuthority(() =>
            this.recoverPendingInstanceActivation(sink, pending, signal)
          );
        } else {
          const release = this.options.creationStore?.releaseEndedReservation;
          if (release === undefined)
            throw new Error('Reservation lifecycle recovery requires a Location repository.');
          if (
            await release.call(
              this.options.creationStore,
              encodeAuthorityKey('instance_spot', pending.spotId),
              pending.pending.storeVersion,
              signal
            )
          )
            await this.clearRecoveryRoot(pending.pending.requestReference, signal);
        }
      }

      for (const route of current.values()) {
        const recovery = route.activationRecovery;
        if (
          route.meshName !== meshName ||
          !routingIdsEqual(status.routingId, route.instanceRoute.targetNodeRid) ||
          status.lifecycleGeneration !== route.instanceRoute.targetNodeGeneration
        )
          continue;
        if (recovery.replayCursor === recovery.inboxSequence) {
          await this.recoverScannedAuthority(() =>
            sink.completeRecoveredInstanceActivation(
              {
                targetSpotId: route.instanceRoute.targetSpotId,
                stableType: route.stableType,
                targetNodeRid: route.instanceRoute.targetNodeRid,
                targetNodeGeneration: route.instanceRoute.targetNodeGeneration,
                descriptorVersion: status.descriptorRevision.toString()
              },
              route.instanceRoute,
              null
            )
          );
        } else {
          await this.recoverScannedAuthority(() =>
            this.recoverInstanceActivation(sink, route, recovery, null, signal)
          );
        }
      }
    }
  }

  private async recoverScannedAuthority(
    operation: () => Promise<unknown> | undefined
  ): Promise<void> {
    try {
      await operation();
    } catch (error) {
      if (
        !(error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost)
      ) {
        throw error;
      }
      this.options.reportError(error);
    }
  }

  private async recoverInstanceActivation(
    sink: StatefulAuthorityRouteSink,
    route: InstanceActivationRecoveryRoute,
    recovery: ServiceActivationRecoveryState,
    expectedCurrentRoute: ServiceInstanceRouteFence | null,
    signal?: AbortSignal
  ): Promise<boolean> {
    const envelope = await this.readRecoveryEnvelope(recovery, signal);
    const status = sink.status();
    if (
      envelope.targetMeshName !== route.meshName ||
      envelope.target.stableType !== route.stableType ||
      envelope.target.targetSpotId !== route.instanceRoute.targetSpotId ||
      envelope.target.targetNodeRid !== route.instanceRoute.targetNodeRid ||
      envelope.target.targetNodeGeneration !== route.instanceRoute.targetNodeGeneration ||
      envelope.target.descriptorVersion !== status.descriptorRevision.toString()
    ) {
      this.options.reportError(
        new Error('Instance activation recovery envelope does not match Ready authority.')
      );
      return false;
    }
    return (
      (await sink.recoverInstanceActivation(
        envelope,
        route.instanceRoute,
        expectedCurrentRoute
      )) !== false
    );
  }

  private async recoverPendingInstanceActivation(
    sink: StatefulAuthorityRouteSink,
    recovery: PendingInstanceActivationRecovery,
    signal?: AbortSignal
  ): Promise<void> {
    const envelope = await this.readRecoveryEnvelope(
      {
        reference: recovery.pending.requestReference,
        sha256: recovery.pending.requestSha256,
        encodedSize: Number(recovery.pending.requestEncodedSize),
        inboxSequence: 1n,
        replayCursor: 0n
      },
      signal
    );
    const status = sink.status();
    if (
      envelope.targetMeshName !== recovery.targetMeshName ||
      envelope.target.stableType !== recovery.stableType ||
      envelope.target.targetSpotId !== recovery.spotId ||
      envelope.target.targetNodeRid !== recovery.targetNodeRid ||
      envelope.target.targetNodeGeneration !== recovery.targetNodeGeneration ||
      envelope.target.descriptorVersion !== status.descriptorRevision.toString()
    ) {
      const creationStore = this.options.creationStore;
      if (creationStore === undefined) {
        this.options.reportError(
          new Error('Pending Instance activation mismatch requires an object creation store.')
        );
        return;
      }
      const aborted = await creationStore.abort(
        {
          key: { kind: 'instance_spot', globalId: recovery.spotId },
          reservationId: recovery.pending.reservationId,
          expectedStoreVersion: recovery.pending.storeVersion,
          target: {
            meshName: recovery.pending.meshName,
            nodeRid: recovery.pending.nodeRid as never,
            nodeLifecycleGeneration: recovery.pending.nodeGeneration,
            owner: {
              ownerId: recovery.pending.ownerId,
              leaseGeneration: recovery.pending.ownerLeaseGeneration
            }
          }
        },
        signal
      );
      if (aborted.kind === 'aborted' || aborted.kind === 'alreadyAborted') {
        await this.clearRecoveryRoot(recovery.pending.requestReference, signal);
      }
      return;
    }
    if ((await sink.recoverPendingInstanceActivation(envelope, recovery.pending, null)) === false)
      return;
  }

  private async clearRecoveryRoot(reference: string, signal?: AbortSignal): Promise<void> {
    if (this.options.relocationStore === undefined)
      throw new Error('Instance activation recovery requires a Relocation Store.');
    await this.options.relocationStore.delete(relocationBlobReference(reference), signal);
  }

  private async readRecoveryEnvelope(
    recovery: ServiceActivationRecoveryState,
    signal?: AbortSignal
  ): Promise<ServiceInstanceActivationRecoveryEnvelope> {
    const relocationStore = this.options.relocationStore;
    if (relocationStore === undefined) {
      throw new Error('Instance activation recovery requires a Relocation Store.');
    }
    const result = await relocationStore.read(relocationBlobReference(recovery.reference), signal);
    if (result.kind !== 'found') {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.DataLost,
        `Instance activation recovery payload '${recovery.reference}' is missing.`
      );
    }
    const payload = result.bytes;
    const sha256 = createHash('sha256').update(payload).digest();
    if (
      payload.byteLength !== recovery.encodedSize ||
      !sha256.equals(Buffer.from(recovery.sha256))
    ) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.DataLost,
        `Instance activation recovery payload '${recovery.reference}' failed integrity validation.`
      );
    }
    return decodeInstanceActivationRecoveryEnvelope(payload);
  }

  private async readCompleteSnapshot(
    signal?: AbortSignal
  ): Promise<CompleteAuthoritySnapshot | undefined> {
    const candidates = new Map<
      string,
      { readonly key: ZLinkAuthorityKey; readonly snapshot: ZLinkAuthoritySnapshot }
    >();
    let cursor: Parameters<ZLinkAuthorityStore['listAuthorities']>[1];
    do {
      const page = await this.options.store.listAuthorities(
        '',
        cursor,
        this.options.pageSize,
        signal
      );
      if (page.kind === 'scanExpired') return undefined;
      for (const entry of page.items) {
        // listAuthorities returns the key and the snapshot observed by the
        // same bounded scan. Re-reading every key here adds one store round
        // trip per authority and can observe a different version from the
        // scan that selected the key.
        candidates.set(entry.key.value, entry);
      }
      cursor = page.nextCursor;
    } while (cursor !== undefined);

    const result = new Map<string, InstanceActivationRecoveryRoute>();
    const pending: PendingInstanceActivationRecovery[] = [];
    const actors: ZLinkAuthoritySnapshot[] = [];
    const relocationCodec = new ServiceRelocationAuthorityPayloadCodec();
    for (const { key, snapshot: scanned } of candidates.values()) {
      await this.recoverScannedAuthority(async () => {
        let current: ZLinkAuthorityReadResult = scanned;
        let decoded = decodeAuthoritySnapshot(scanned, relocationCodec);
        if (authorityNeedsExactRead(decoded)) {
          current = await this.options.store.readAuthority(key, signal);
          if (current.kind !== 'snapshot') return;
          if (current.storeVersion.value !== scanned.storeVersion.value) {
            decoded = decodeAuthoritySnapshot(current, relocationCodec);
          }
        }
        const route = authorityRoute(current, decoded.readySpot);
        if (route !== undefined) result.set(key.value, route);
        if (decoded.actor !== undefined) actors.push(current);
        if (decoded.pending !== undefined) pending.push(decoded.pending);
      });
    }
    return { routes: result, pending, actors };
  }
}

function decodeAuthoritySnapshot(
  snapshot: ZLinkAuthoritySnapshot,
  relocationCodec: ServiceRelocationAuthorityPayloadCodec
) {
  const actor =
    snapshot.allocation.state === 'active' && snapshot.allocation.objectKind === 'actor'
      ? decodeActorAuthorityIdentity(snapshot.payload, snapshot.objectGeneration)
      : undefined;
  return {
    actor,
    readySpot:
      actor === undefined
        ? decodeServiceReadySpotAuthority(
            serviceRelocationAuthorityApplicationPayload(snapshot.payload)
          )
        : undefined,
    relocation: relocationCodec.read(snapshot.payload),
    pending: pendingInstanceActivation(snapshot)
  };
}

function authorityNeedsExactRead(decoded: ReturnType<typeof decodeAuthoritySnapshot>): boolean {
  return (
    decoded.pending !== undefined ||
    decoded.relocation !== undefined ||
    decoded.readySpot?.activationRecovery !== undefined ||
    decoded.actor !== undefined
  );
}

function pendingInstanceActivation(
  snapshot: ZLinkAuthoritySnapshot
): PendingInstanceActivationRecovery | undefined {
  const allocation = snapshot.allocation;
  const projection = snapshot.pendingCreation;
  if (
    allocation.state !== 'reserved' ||
    allocation.objectKind !== 'instance_spot' ||
    projection === undefined
  )
    return undefined;
  const decoded = decodeServiceInstanceAuthorityPayload(snapshot.payload);
  if (
    decoded?.state !== 'coldActivating' ||
    decoded.stableType !== allocation.stableType ||
    decoded.ownerId !== snapshot.ownerId ||
    decoded.ownerLeaseGeneration !== snapshot.ownerLeaseGeneration ||
    decoded.ownerMeshName !== allocation.descriptor.meshName ||
    decoded.ownerNodeGeneration !== allocation.descriptorLifecycleGeneration ||
    !routingIdsEqual(decoded.ownerNodeRid, allocation.descriptor.rid)
  ) {
    return undefined;
  }
  return {
    targetMeshName: allocation.descriptor.meshName,
    targetNodeRid: String(allocation.descriptor.rid),
    targetNodeGeneration: allocation.descriptorLifecycleGeneration,
    stableType: allocation.stableType,
    spotId: decoded.spotId,
    pending: {
      reservationId: projection.reservationId,
      storeVersion: snapshot.storeVersion.value,
      objectGeneration: snapshot.objectGeneration,
      authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
      ownerId: snapshot.ownerId,
      ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
      meshName: allocation.descriptor.meshName,
      nodeRid: String(allocation.descriptor.rid),
      nodeGeneration: allocation.descriptorLifecycleGeneration,
      requestReference: projection.requestContentReference,
      requestSha256: projection.requestSha256,
      requestEncodedSize: projection.requestEncodedSize
    }
  };
}

function authorityRoute(
  snapshot: ZLinkAuthoritySnapshot,
  decoded: ReturnType<typeof decodeServiceReadySpotAuthority>
): InstanceActivationRecoveryRoute | undefined {
  const allocation = snapshot.allocation;
  if (
    allocation.state !== 'active' ||
    allocation.objectKind !== 'instance_spot' ||
    allocation.descriptor.meshName.length === 0 ||
    decoded === undefined ||
    decoded.activationRecovery === undefined ||
    decoded.kind !== allocation.objectKind ||
    decoded.stableType !== allocation.stableType ||
    decoded.ownerId !== snapshot.ownerId ||
    decoded.ownerLeaseGeneration !== snapshot.ownerLeaseGeneration ||
    decoded.ownerMeshName !== allocation.descriptor.meshName ||
    decoded.ownerNodeGeneration !== allocation.descriptorLifecycleGeneration ||
    !routingIdsEqual(decoded.ownerNodeRid, allocation.descriptor.rid)
  ) {
    return undefined;
  }
  const spotId = decoded.spotId;
  const targetNodeRid = String(allocation.descriptor.rid);
  return {
    stableType: allocation.stableType,
    meshName: allocation.descriptor.meshName,
    instanceRoute: {
      targetNodeRid,
      targetNodeGeneration: allocation.descriptorLifecycleGeneration,
      targetSpotId: spotId,
      objectGeneration: snapshot.objectGeneration,
      ownerId: snapshot.ownerId,
      authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
      leaseGeneration: snapshot.ownerLeaseGeneration,
      storeVersion: snapshot.storeVersion.value
    },
    activationRecovery: decoded.activationRecovery
  };
}

function asStatefulAuthorityRouteSink(
  node: ZLinkBackendMeshNode
): StatefulAuthorityRouteSink | undefined {
  const candidate = node as ZLinkBackendMeshNode & Partial<StatefulAuthorityRouteSink>;
  return typeof candidate.recoverInstanceActivation === 'function' &&
    typeof candidate.completeRecoveredInstanceActivation === 'function'
    ? (candidate as StatefulAuthorityRouteSink)
    : undefined;
}
