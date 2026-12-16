import { ZLinkSpotKind, type RoutingId } from '../../contracts';
import {
  decodeActorAuthorityPayload,
  encodeActorAuthorityPayload
} from '../actors/actor-authority-payload-codec';
import {
  decodeSpotAuthority,
  rewriteServiceAuthorityRoute
} from '../foundation/service-authority-payload-codec';
import { serviceRelocationAuthorityApplicationPayload } from '../foundation/service-relocation-runtime';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { routingIdsEqual } from '../routing-id';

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
  const actor = decodeActorAuthorityPayload(application);
  if (target.ownerTransition === 'preserve') {
    const authority =
      actor === undefined
        ? decodeSpotAuthority(application)
        : {
            ownerId: actor.ownerId,
            ownerLeaseGeneration: actor.ownerLeaseGeneration,
            ownerMeshName: actor.meshName,
            ownerNodeRid: actor.nodeRid,
            ownerNodeGeneration: actor.nodeGeneration
          };
    if (authority === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RelocationDataLost,
        'Relocation authority payload is invalid.'
      );
    }
    if (
      authority.ownerId !== target.owner.ownerId ||
      authority.ownerLeaseGeneration !== target.owner.leaseGeneration ||
      authority.ownerMeshName !== target.descriptor.meshName ||
      !routingIdsEqual(authority.ownerNodeRid, target.descriptor.rid) ||
      authority.ownerNodeGeneration !== target.nodeGeneration
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RelocationDataLost,
        'Preserved authority owner location differs from the aggregate target.'
      );
    }
    return application;
  }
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
