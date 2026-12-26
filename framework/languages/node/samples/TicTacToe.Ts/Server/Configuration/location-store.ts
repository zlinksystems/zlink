import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';
import type { TicTacToeSampleConfig } from './sample-config';

function createTicTacToeLocationStore(
  config: Pick<TicTacToeSampleConfig, 'locationEndpoint' | 'locationNamespace'>
): ZLinkEtcdLocationStore {
  return new ZLinkEtcdLocationStore({
    endpoints: [config.locationEndpoint],
    namespace: config.locationNamespace
  });
}

export { createTicTacToeLocationStore };
