import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';
import type { ZLinkLocationOptions } from '@zlink-systems/framework';
import type { SupportChatServerConfig } from './sample-config';

function createSupportChatLocationStore(
  config: Pick<SupportChatServerConfig, 'locationEndpoint' | 'locationNamespace'>
): ZLinkEtcdLocationStore {
  return new ZLinkEtcdLocationStore({
    endpoints: [config.locationEndpoint],
    namespace: config.locationNamespace
  });
}

function supportChatLocationOptions(options: ZLinkLocationOptions): void {
  options
    .pollingIntervalMs(100)
    .ownerLeaseRenewIntervalMs(1000)
    .ownerLeaseTtlMs(5000)
    .ownerLeaseFencingMarginMs(1_100)
    .ownerLeaseRenewTimeoutMs(500);
}

export { createSupportChatLocationStore, supportChatLocationOptions };
