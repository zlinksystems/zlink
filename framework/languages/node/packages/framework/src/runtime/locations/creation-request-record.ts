import type {
  ZLinkCreationRequestContent,
  ZLinkObjectReserveRequest,
  ZLinkPendingObjectCreation
} from './internal-location-contracts';
import type { ZLinkObjectCreationStore } from './internal-store-contracts';

export function describeCreationRequest(_request: ZLinkObjectReserveRequest): {
  content?: ZLinkCreationRequestContent;
  bytes?: Uint8Array;
} {
  return {};
}

export function clonePendingCreation(
  pending: ZLinkPendingObjectCreation
): ZLinkPendingObjectCreation {
  return { reservationId: pending.reservationId };
}

export function matchesCreationRequest(
  _pending: ZLinkPendingObjectCreation,
  _bytes: Uint8Array
): boolean {
  return false;
}

export async function readCreationRequest(
  _store: Pick<ZLinkObjectCreationStore, 'readCreationRequest'>,
  _pending: ZLinkPendingObjectCreation,
  _signal?: AbortSignal
): Promise<Uint8Array | undefined> {
  return undefined;
}
