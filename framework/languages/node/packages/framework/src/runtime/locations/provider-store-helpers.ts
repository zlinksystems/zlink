import type { ZLinkStoreKey, ZLinkStoreVersion } from '../../contracts';
import {
  ZLinkInMemoryLocationStore,
  getInMemoryLocationStoreStats,
  type ZLinkInMemoryLocationStoreInternalOptions,
  type ZLinkInMemoryLocationStoreStats
} from '../../contracts/Locations/ZLinkInMemoryLocationStore';

export const PROVIDER_STORAGE_NAMESPACE_PREFIX = 'zlink:v11:';

export function storeKey(value: string): ZLinkStoreKey {
  return { value } as ZLinkStoreKey;
}

export function storeVersion(value: string): ZLinkStoreVersion {
  return { value } as ZLinkStoreVersion;
}

export function createInMemoryLocationStoreForTesting(
  options?: ZLinkInMemoryLocationStoreInternalOptions
): ZLinkInMemoryLocationStore {
  return new ZLinkInMemoryLocationStore(options);
}

export class EmptyLocationStoreForTesting extends ZLinkInMemoryLocationStore {
  constructor(now?: () => Date) {
    const baseMs = now?.().getTime();
    super({
      ...(now !== undefined && baseMs !== undefined
        ? {
            wallClock: () => baseMs,
            monotonicNs: () => BigInt(now().getTime() - baseMs) * 1_000_000n
          }
        : {}),
      seedInitialCounters: false
    });
  }
}

export function createEmptyInMemoryLocationStoreForTesting(
  now?: () => Date
): ZLinkInMemoryLocationStore {
  return new EmptyLocationStoreForTesting(now);
}

export function getInMemoryLocationStoreStatsForTesting(
  store: ZLinkInMemoryLocationStore
): ZLinkInMemoryLocationStoreStats {
  return getInMemoryLocationStoreStats(store);
}
