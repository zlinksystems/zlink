import { ZLinkHttpClient } from '@zlink-systems/http-client';
import { SampleNames } from '../Shared/Configuration/sample-names';
import { loadSampleConfig } from './Configuration/sample-config';
import { ShoppingMallClientScenario } from './shoppingmall-client-scenario';

async function main(): Promise<void> {
  const config = loadSampleConfig();
  const apiA = ZLinkHttpClient.create(config.apiAHttpUrl)
    .timeout(SampleNames.httpRequestTimeout)
    .build();
  const apiB = ZLinkHttpClient.create(config.apiBHttpUrl)
    .timeout(SampleNames.httpRequestTimeout)
    .build();
  try {
    await new ShoppingMallClientScenario().run(
      apiA,
      apiB,
      config,
      AbortSignal.timeout(SampleNames.httpRequestTimeout)
    );
  } finally {
    await Promise.allSettled([apiA.close(), apiB.close()]);
  }
  console.log('shoppingmall=completed');
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});

export {};
