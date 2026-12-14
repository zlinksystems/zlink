import {
  ZLINK_PROVIDER_MAX_KEY_BYTES,
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES,
  type ZLinkStoreScanRequest,
  type ZLinkStoreWriteRequest
} from '../../contracts/Locations/Stores';
import { ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES } from '../../contracts/Configuration/InternalDefaults';
import type { ZLinkBlobReference } from '../../contracts/Locations/RelocationStore';

// In Unicode mode the range matches only unpaired UTF-16 surrogates.
const unpairedSurrogate = /[\uD800-\uDFFF]/u;

export function storeTextSize(value: string, minimum: number, maximum: number): number {
  if (typeof value !== 'string' || unpairedSurrogate.test(value)) {
    throw new TypeError('Store input must be well-formed UTF-8 text.');
  }
  const size = Buffer.byteLength(value, 'utf8');
  if (size < minimum || size > maximum) {
    throw new RangeError('Store input exceeds its UTF-8 bounds.');
  }
  return size;
}

export function storeKeySize(value: string): number {
  return storeTextSize(value, 1, ZLINK_PROVIDER_MAX_KEY_BYTES);
}

export function validateStoreScanRequest(request: ZLinkStoreScanRequest): void {
  storeTextSize(request.prefix, 0, ZLINK_PROVIDER_MAX_KEY_BYTES);
  if (
    !Number.isInteger(request.limit) ||
    request.limit < 1 ||
    request.limit > ZLINK_PROVIDER_MAX_PAGE_SIZE
  ) {
    throw new RangeError(
      `Location Store scan limit must be in 1..${ZLINK_PROVIDER_MAX_PAGE_SIZE}.`
    );
  }
  if (request.cursor !== undefined) {
    storeTextSize(request.cursor.value, 1, ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES);
  }
}

export function validateBlobReference(reference: ZLinkBlobReference): string {
  storeTextSize(reference.value, 1, ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES);
  return reference.value;
}

export const MAX_TIME_MS = 9_223_372_036_854n;

export function storeExpiryMs(now: number, duration: number): number {
  const expiry = now + duration;
  if (expiry > MAX_TIME_MS) throw new RangeError('Store expiry exceeds its range.');
  return expiry;
}

function requireStoreRetentionMs(milliseconds: number): number {
  if (
    typeof milliseconds !== 'number' ||
    !Number.isSafeInteger(milliseconds) ||
    milliseconds <= 0
  ) {
    throw new RangeError('Invalid Store retention.');
  }
  return milliseconds;
}

export function roundStoreRetentionMs(milliseconds: number): number {
  return storeExpiryMs(0, requireStoreRetentionMs(milliseconds));
}

/** Resolves expiring puts once the provider has observed StoreNow. */
export function storeWriteExpiries(
  mutations: ZLinkStoreWriteRequest['mutations'],
  storeNow: number
): ReadonlyMap<string, number> | undefined {
  let expiries: Map<string, number> | undefined;
  for (const mutation of mutations) {
    if (mutation.kind === 'put' && mutation.retentionMs !== undefined) {
      expiries ??= new Map();
      expiries.set(
        mutation.key.value,
        storeExpiryMs(storeNow, requireStoreRetentionMs(mutation.retentionMs))
      );
    }
  }
  return expiries;
}
