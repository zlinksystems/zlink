import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';
import type { ZLinkLocationOptions } from '@zlink-systems/framework';
import type { BingoSampleConfig } from './sample-config';

function createBingoLocationStore(
  config: Pick<BingoSampleConfig, 'locationEndpoint' | 'locationNamespace'>
): ZLinkEtcdLocationStore {
  return new ZLinkEtcdLocationStore({
    endpoints: [config.locationEndpoint],
    namespace: config.locationNamespace
  });
}

function bingoLocationOptions(options: ZLinkLocationOptions): void {
  options
    .pollingIntervalMs(100)
    .ownerLeaseRenewIntervalMs(10_000)
    .ownerLeaseTtlMs(30_000)
    .ownerLeaseFencingMarginMs(5_000)
    .ownerLeaseRenewTimeoutMs(3_000);
}

export { bingoLocationOptions, createBingoLocationStore };
