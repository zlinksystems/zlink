'use strict';

const {
  ZLinkInMemoryLocationStore,
  getInMemoryLocationStoreStats
} = require('../../../packages/framework/dist/contracts/Locations/ZLinkInMemoryLocationStore');

function createInMemoryLocationStoreForTesting(options) {
  return new ZLinkInMemoryLocationStore(options);
}

class EmptyLocationStoreForTesting extends ZLinkInMemoryLocationStore {
  constructor(now, nextVersion) {
    const baseMs = now?.().getTime();
    super({
      ...(now === undefined
        ? {}
        : {
            wallClock: () => baseMs,
            monotonicNs: () => BigInt(now().getTime() - baseMs) * 1_000_000n
          }),
      nextVersion,
      seedInitialCounters: false
    });
  }
}

function createEmptyInMemoryLocationStoreForTesting(now, nextVersion) {
  return new EmptyLocationStoreForTesting(now, nextVersion);
}

module.exports = {
  createInMemoryLocationStoreForTesting,
  EmptyLocationStoreForTesting,
  createEmptyInMemoryLocationStoreForTesting,
  getInMemoryLocationStoreStatsForTesting: getInMemoryLocationStoreStats
};
