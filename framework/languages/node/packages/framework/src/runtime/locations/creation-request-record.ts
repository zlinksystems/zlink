import { createHash } from 'node:crypto';
import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import type {
  ZLinkObjectReserveRequest,
  ZLinkPendingObjectCreation
} from './internal-location-contracts';
import type { ZLinkObjectCreationStore } from './internal-store-contracts';

const RECORD_REFERENCE = 'record-v1';

export function describeCreationRequest(request: ZLinkObjectReserveRequest): {
  content: Omit<ZLinkPendingObjectCreation, 'reservationId'>;
  bytes?: Uint8Array;
} {
  const { intent } = request;
  if (request.key.kind === 'instance_spot') {
    if ('requestBytes' in intent) {
      throw new TypeError('Instance Spot creation requires a Relocation Store reference.');
    }
    return {
      content: {
        requestContentReference: intent.requestContentReference,
        requestSha256: Buffer.from(intent.requestSha256),
        requestEncodedSize: intent.requestEncodedSize
      }
    };
  }
  if (!('requestBytes' in intent) || !(intent.requestBytes instanceof Uint8Array)) {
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

export function matchesCreationRequest(
  pending: ZLinkPendingObjectCreation,
  bytes: Uint8Array
): boolean {
  return (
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
