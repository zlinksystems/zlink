import {
  ZLINK_PROVIDER_MAX_KEY_BYTES,
  ZLINK_PROVIDER_MAX_PAGE_SIZE,
  ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES,
  ZLINK_PROVIDER_MAX_VALUE_BYTES,
  ZLINK_PROVIDER_MAX_VERSION_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_BYTES,
  ZLINK_PROVIDER_MAX_WRITE_KEYS,
  type ZLinkStoreScanRequest,
  type ZLinkStoreWriteRequest
} from '../../contracts/Locations/Stores';
import { ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES } from '../../contracts/Configuration/InternalDefaults';
import type { ZLinkBlobReference } from '../../contracts/Locations/RelocationStore';

// In Unicode mode the range matches only unpaired UTF-16 surrogates.
const unpairedSurrogate = /[\uD800-\uDFFF]/u;

export function storeTextSize(
  value: string,
  minimum: number,
  maximum: number,
  requireWellFormed = true
): number {
  if (typeof value !== 'string' || (requireWellFormed && unpairedSurrogate.test(value))) {
    throw new TypeError('Store input must be well-formed UTF-8 text.');
  }
  const size = Buffer.byteLength(value, 'utf8');
  if (size < minimum || size > maximum) {
    throw new RangeError('Store input exceeds its UTF-8 bounds.');
  }
  return size;
}

export function storeKeySize(value: string, errorMessage?: string): number {
  if (errorMessage === undefined) return storeTextSize(value, 1, ZLINK_PROVIDER_MAX_KEY_BYTES);
  const size = Buffer.byteLength(value, 'utf8');
  if (size < 1 || size > ZLINK_PROVIDER_MAX_KEY_BYTES) {
    throw new RangeError(errorMessage);
  }
  return size;
}

export function validateStoreScanRequest(
  request: ZLinkStoreScanRequest,
  messages?: { readonly prefix?: string; readonly limit?: string },
  requireWellFormed = true
): void {
  if (messages === undefined)
    storeTextSize(request.prefix, 0, ZLINK_PROVIDER_MAX_KEY_BYTES, requireWellFormed);
  const prefixSize = Buffer.byteLength(request.prefix, 'utf8');
  if (prefixSize < 0 || prefixSize > ZLINK_PROVIDER_MAX_KEY_BYTES) {
    if (messages?.prefix !== undefined) throw new RangeError(messages.prefix);
    storeTextSize(request.prefix, 0, ZLINK_PROVIDER_MAX_KEY_BYTES);
  }
  if (
    !Number.isInteger(request.limit) ||
    request.limit < 1 ||
    request.limit > ZLINK_PROVIDER_MAX_PAGE_SIZE
  ) {
    throw new RangeError(
      messages?.limit ?? `Location Store scan limit must be in 1..${ZLINK_PROVIDER_MAX_PAGE_SIZE}.`
    );
  }
  if (request.cursor !== undefined) {
    storeTextSize(request.cursor.value, 1, ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES, requireWellFormed);
  }
}

export function validateBlobReference(reference: ZLinkBlobReference): string {
  const value = reference.value;
  const size = Buffer.byteLength(value, 'utf8');
  if (size < 1 || size > ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES)
    throw new RangeError(
      `Relocation Store reference must contain 1..${ZLINK_RELOCATION_MAX_BLOB_REFERENCE_BYTES.toLocaleString('en-US')} UTF-8 bytes.`
    );
  return reference.value;
}

export function validateStoreCursor(value: string, errorMessage?: string): string {
  if (errorMessage === undefined) {
    storeTextSize(value, 1, ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES);
    return value;
  }
  const size = Buffer.byteLength(value, 'utf8');
  if (size < 1 || size > ZLINK_PROVIDER_MAX_SCAN_CURSOR_BYTES) {
    throw new RangeError(errorMessage);
  }
  return value;
}

export const MAX_TIME_MS = 9_223_372_036_854n;

export function storeExpiryMs(now: number, duration: number): number {
  const expiry = now + duration;
  if (expiry > MAX_TIME_MS) throw new RangeError('Store expiry exceeds its range.');
  return expiry;
}

function requireStoreRetentionMs(
  milliseconds: number,
  errorMessage = 'Invalid Store retention.'
): number {
  if (
    typeof milliseconds !== 'number' ||
    !Number.isSafeInteger(milliseconds) ||
    milliseconds <= 0
  ) {
    throw new RangeError(errorMessage);
  }
  return milliseconds;
}

export function validateStoreRetentionMs(milliseconds: number, errorMessage?: string): number {
  return requireStoreRetentionMs(milliseconds, errorMessage);
}

function batchTextSize(value: string, max: number): number {
  if (typeof value !== 'string') throw new TypeError('Store input must be a string.');
  const size = Buffer.byteLength(value);
  if (size < 1 || size > max) throw new RangeError('Store input exceeds its UTF-8 bound.');
  return size;
}

function batchValueSize(value: Uint8Array): number {
  if (!(value instanceof Uint8Array)) throw new TypeError('Store value must be bytes.');
  if (value.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES)
    throw new RangeError(
      `Location Store value exceeds ${ZLINK_PROVIDER_MAX_VALUE_BYTES / (1024 * 1024)} MiB.`
    );
  return value.byteLength;
}

function operandSize(value: bigint): number {
  if (typeof value !== 'bigint') throw new TypeError('Store counter operands must be bigint.');
  return value.toString().length;
}

export class StoreBatchBoundError extends RangeError {
  constructor(message: string) {
    super(message);
  }
}

export function validateStoreWriteRequest(
  request: ZLinkStoreWriteRequest,
  maxRetentionMs = Number.MAX_SAFE_INTEGER
): Set<string> {
  const conditionKeys = new Set<string>();
  const mutationKeys = new Set<string>();
  function addKey(keys: Set<string>, value: string) {
    if (keys.has(value)) throw new RangeError('Duplicate Store write key.');
    keys.add(value);
  }
  for (const condition of request.conditions) {
    switch (condition.kind) {
      case 'sumAtMost':
        for (const key of condition.keys) addKey(conditionKeys, key.value);
        break;
      case 'value':
      case 'version':
      case 'missing':
        addKey(conditionKeys, condition.key.value);
        break;
      default:
        throw new TypeError('Invalid Store condition.');
    }
  }
  for (const mutation of request.mutations) {
    addKey(mutationKeys, mutation.key.value);
    switch (mutation.kind) {
      case 'put': {
        batchValueSize(mutation.bytes);
        const retention = mutation.retentionMs;
        if (
          retention !== undefined &&
          (!Number.isFinite(retention) || retention <= 0 || Math.ceil(retention) > maxRetentionMs)
        )
          throw new RangeError('Invalid Store retention.');
        break;
      }
      case 'add':
        operandSize(mutation.delta);
        break;
      case 'delete':
        break;
      default:
        throw new TypeError('Invalid Store mutation.');
    }
  }
  const keys = new Set([...conditionKeys, ...mutationKeys]);
  const size = storeWriteRequestSize(request);
  if (keys.size > ZLINK_PROVIDER_MAX_WRITE_KEYS)
    throw new StoreBatchBoundError(
      `Store batch has ${keys.size.toLocaleString('en-US')} keys; maximum is ${ZLINK_PROVIDER_MAX_WRITE_KEYS.toLocaleString('en-US')}.`
    );
  if (size > ZLINK_PROVIDER_MAX_WRITE_BYTES)
    throw new StoreBatchBoundError(
      `Store batch is ${size.toLocaleString('en-US')} bytes; maximum is 4 MiB.`
    );
  return keys;
}

export function storeWriteRequestSize(request: ZLinkStoreWriteRequest): number {
  let size = 0;
  const addKey = (value: string) => {
    size += batchTextSize(value, ZLINK_PROVIDER_MAX_KEY_BYTES);
  };
  for (const condition of request.conditions) {
    switch (condition.kind) {
      case 'sumAtMost':
        for (const key of condition.keys) addKey(key.value);
        size += operandSize(condition.delta) + operandSize(condition.limit);
        break;
      case 'value':
        size += batchValueSize(condition.expected);
        addKey(condition.key.value);
        break;
      case 'version':
        size += batchTextSize(condition.expected.value, ZLINK_PROVIDER_MAX_VERSION_BYTES);
        addKey(condition.key.value);
        break;
      case 'missing':
        addKey(condition.key.value);
        break;
    }
  }
  for (const mutation of request.mutations) {
    addKey(mutation.key.value);
    if (mutation.kind === 'put') size += batchValueSize(mutation.bytes);
    else if (mutation.kind === 'add') size += operandSize(mutation.delta);
  }
  return size;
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
