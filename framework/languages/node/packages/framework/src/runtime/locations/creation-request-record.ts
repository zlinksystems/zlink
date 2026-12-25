import { createHash } from 'node:crypto';
import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import type {
  ZLinkCreationRequestContent,
  ZLinkObjectReserveRequest,
  ZLinkPendingObjectCreation
} from './internal-location-contracts';
import type { ZLinkObjectCreationStore } from './internal-store-contracts';

const RECORD_REFERENCE = 'record-v1';

export function describeCreationRequest(request: ZLinkObjectReserveRequest): {
  content?: ZLinkCreationRequestContent;
  bytes?: Uint8Array;
} {
  const { intent } = request;
  if (request.key.kind === 'instance_spot') {
    if (intent.requestBytes !== undefined) {
      throw new TypeError('Instance Spot creation does not store its request.');
    }
    return {};
  }
  if (!(intent.requestBytes instanceof Uint8Array)) {
    throw new TypeError('Actor and User Spot creation require request bytes.');
  }
  if (intent.requestBytes.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
    throw new RangeError('Creation request exceeds the Location Store value limit.');
  }
  const bytes = Buffer.from(intent.requestBytes);
  return {
    bytes,
    content: {
      requestContentReference: RECORD_REFERENCE,
      requestSha256: createHash('sha256').update(bytes).digest(),
      requestEncodedSize: BigInt(bytes.byteLength)
    }
  };
}

export function clonePendingCreation(
  pending: ZLinkPendingObjectCreation
): ZLinkPendingObjectCreation {
  return pending.requestSha256 === undefined
    ? pending
    : { ...pending, requestSha256: Buffer.from(pending.requestSha256) };
}

export function matchesCreationRequest(
  pending: ZLinkPendingObjectCreation,
  bytes: Uint8Array
): boolean {
  return (
    pending.requestSha256 !== undefined &&
    BigInt(bytes.byteLength) === pending.requestEncodedSize &&
    createHash('sha256').update(bytes).digest().equals(pending.requestSha256)
  );
}

export async function readCreationRequest(
  store: Pick<ZLinkObjectCreationStore, 'readCreationRequest'>,
  pending: ZLinkPendingObjectCreation,
  signal?: AbortSignal
): Promise<Uint8Array | undefined> {
  if (pending.requestContentReference !== RECORD_REFERENCE) return undefined;
  const bytes = await store.readCreationRequest(pending.reservationId, signal);
  return bytes !== undefined && matchesCreationRequest(pending, bytes) ? bytes : undefined;
}
