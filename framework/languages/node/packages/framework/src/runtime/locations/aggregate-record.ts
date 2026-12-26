import type { ZLinkStoreKey } from '../../contracts';
import { PROVIDER_STORAGE_NAMESPACE_PREFIX, storeKey } from './in-memory-provider-location-store';
import type { ZLinkAggregateFence } from './internal-location-contracts';

export const AGGREGATE_PREFIX = PROVIDER_STORAGE_NAMESPACE_PREFIX + 'aggregate:';

export function aggregateKey(fence: ZLinkAggregateFence): ZLinkStoreKey {
  return storeKey(
    `${AGGREGATE_PREFIX}${encodeURIComponent(fence.aggregateId.value)}:${fence.aggregateGeneration}`
  );
}

export function jsonObject(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Expected a JSON object.');
  }
  return value as Record<string, unknown>;
}

export function generation(value: unknown): bigint {
  const decimal = typeof value === 'object' ? jsonObject(value).$bigint : value;
  if (typeof decimal !== 'string' || !/^[1-9]\d{0,19}$/.test(decimal)) {
    throw new TypeError('Invalid aggregate generation.');
  }
  const result = BigInt(decimal);
  if (result > (1n << 64n) - 1n) throw new RangeError('Invalid aggregate generation.');
  return result;
}
