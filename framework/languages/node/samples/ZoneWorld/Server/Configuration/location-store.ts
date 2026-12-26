import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';
import type { ZLinkLocationOptions } from '@zlink-systems/framework';
import type { SharedSettings } from './configuration';

function createZoneWorldLocationStore(shared: SharedSettings): ZLinkEtcdLocationStore {
  return new ZLinkEtcdLocationStore({
    endpoints: [shared.locationEndpoint],
    namespace: shared.locationNamespace
  });
}

//  owner lease는 Location runtime 5절이 정한 기본값을 그대로 쓴다. ZoneWorld 스펙은 report TTL
//  15초(2.2)만 정하고 owner lease 재정의를 요구하지 않으므로 어떤 역할도 덮어쓰지 않는다.
function zoneWorldLocationOptions(options: ZLinkLocationOptions): void {
  options.pollingIntervalMs(100);
}

export { createZoneWorldLocationStore, zoneWorldLocationOptions };
