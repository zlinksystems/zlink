import { ZLinkInMemoryLocationStore } from '../../../packages/framework/src/contracts/Locations/ZLinkInMemoryLocationStore';

// The M6C harness compiles the framework from source in its own module tree.
export function createEmptyInMemoryLocationStoreForTesting(
  now?: () => Date
): ZLinkInMemoryLocationStore {
  const baseMs = now?.().getTime();
  return new ZLinkInMemoryLocationStore({
    ...(now !== undefined && baseMs !== undefined
      ? {
          wallClock: () => baseMs,
          monotonicNs: () => BigInt(now().getTime() - baseMs) * 1_000_000n
        }
      : {}),
    seedInitialCounters: false
  });
}
