import { ZLinkSpotKind, type RoutingId } from '../../contracts';
import {
  decodeActorAuthorityPayload,
  encodeActorAuthorityPayload,
  relocatingActorAuthorityApplicationPayload
} from '../actors/actor-authority-payload-codec';
import { rewriteServiceAuthorityRoute } from '../foundation/service-authority-payload-codec';
import { serviceRelocationAuthorityApplicationPayload } from '../foundation/service-relocation-runtime';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { decodeAuthorityPayloadV1DurableFormat } from '../protocol/service_wire_codec.generated';
import { encodeRoutingIdStorageHex } from '../routing-id';

export function projectRelocationAuthorityPayload(
  payload: Uint8Array,
  target: {
    readonly owner: ZLinkLocationOwnerToken;
    readonly descriptor: { readonly meshName: string; readonly rid: string };
    readonly nodeGeneration: bigint;
    readonly objectGeneration: bigint;
    readonly actorSpotId?: string;
    readonly actorSpotGeneration?: bigint;
    readonly actorSpotKind?: ZLinkSpotKind.Entry | ZLinkSpotKind.User;
    readonly ownerTransition?: 'newOwner' | 'preserve';
  }
): Uint8Array {
  const application = serviceRelocationAuthorityApplicationPayload(payload);
  const actorPayload = relocatingActorAuthorityApplicationPayload(application);
  if (target.ownerTransition === 'preserve') {
    let authority;
    try {
      authority = decodeAuthorityPayloadV1DurableFormat(actorPayload, {});
    } catch (error) {
      if (!(error instanceof RangeError)) throw error;
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RelocationDataLost,
        'Relocation authority payload is invalid.',
        error
      );
    }
    if (
      authority.ownerId !== target.owner.ownerId ||
      authority.ownerLeaseGeneration !== target.owner.leaseGeneration ||
      authority.ownerMeshName !== target.descriptor.meshName ||
      Buffer.from(authority.ownerNodeRid).toString('hex') !==
        encodeRoutingIdStorageHex(target.descriptor.rid) ||
      authority.ownerNodeGeneration !== target.nodeGeneration
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RelocationDataLost,
        'Preserved authority owner location differs from the aggregate target.'
      );
    }
    return application;
  }
  const actor = decodeActorAuthorityPayload(actorPayload);
  if (actor !== undefined) {
    if (target.objectGeneration <= 0n) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RelocationDataLost,
        'Relocation Actor authority identity is invalid.'
      );
    }
    const projected = encodeActorAuthorityPayload({
      ...actor,
      currentSpotId: target.actorSpotId ?? actor.currentSpotId,
      currentSpotGeneration: target.actorSpotGeneration ?? actor.currentSpotGeneration,
      currentSpotKind: target.actorSpotKind ?? actor.currentSpotKind,
      ownerId: target.owner.ownerId,
      ownerLeaseGeneration: target.owner.leaseGeneration,
      meshName: target.descriptor.meshName,
      nodeRid: target.descriptor.rid as RoutingId,
      nodeGeneration: target.nodeGeneration
    });
    return projected;
  }
  const projected = rewriteServiceAuthorityRoute(application, target.owner, {
    meshName: target.descriptor.meshName,
    nodeRid: target.descriptor.rid as RoutingId,
    nodeGeneration: target.nodeGeneration
  });
  if (projected === undefined) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RelocationDataLost,
      'Relocation authority payload is invalid.'
    );
  }
  return projected;
}
