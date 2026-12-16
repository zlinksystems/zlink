import {
  type ZLinkStoreCondition,
  type ZLinkStoreKey,
  type ZLinkStoreReadResult,
  type ZLinkStoreScanItem,
  type ZLinkStoreWriteRequest
} from '../../contracts/Locations/Stores';

export function conditionFor(key: ZLinkStoreKey, read: ZLinkStoreReadResult): ZLinkStoreCondition {
  return read.kind === 'missing'
    ? { kind: 'missing', key }
    : { kind: 'version', key, expected: read.value.version };
}

export type VersionedStoreItem = Pick<ZLinkStoreScanItem, 'key'> & {
  readonly value: Pick<ZLinkStoreScanItem['value'], 'version'>;
};

export function deleteVersionedStoreItems(
  items: readonly VersionedStoreItem[],
  conditions: readonly ZLinkStoreCondition[]
): ZLinkStoreWriteRequest {
  return {
    conditions: [
      ...conditions,
      ...items.map(({ key, value }) => ({
        kind: 'version' as const,
        key,
        expected: value.version
      }))
    ],
    mutations: items.map(({ key }) => ({ kind: 'delete' as const, key }))
  };
}

export const STORE_COUNTER_MAX = (1n << 63n) - 1n;
export const STORE_COUNTER_MAX_BYTES = STORE_COUNTER_MAX.toString().length;

export function readStoreCounter(bytes: Uint8Array | undefined): bigint | undefined {
  if (bytes === undefined) return 0n;
  if (bytes.byteLength === 0 || bytes.byteLength > STORE_COUNTER_MAX_BYTES) return undefined;
  const decimal = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('latin1');
  if (/[^0-9]/.test(decimal) || (decimal.length > 1 && decimal[0] === '0')) return undefined;
  const value = BigInt(decimal);
  return value <= STORE_COUNTER_MAX ? value : undefined;
}

export function sumStoreCounters(
  condition: Extract<ZLinkStoreCondition, { kind: 'sumAtMost' }>,
  read: (key: string) => bigint | undefined
): boolean | undefined {
  let total = condition.delta;
  for (const key of condition.keys) {
    const value = read(key.value);
    if (value === undefined) return undefined;
    total += value;
  }
  return total <= condition.limit;
}

export function addStoreCounter(current: bigint | undefined, delta: bigint): Buffer | undefined {
  if (current === undefined) return undefined;
  const next = current + delta;
  return next < 0n || next > STORE_COUNTER_MAX ? undefined : Buffer.from(next.toString());
}
