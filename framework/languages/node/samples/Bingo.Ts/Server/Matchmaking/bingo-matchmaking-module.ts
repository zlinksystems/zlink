import { ZLinkModule, zlinkFramework, zlinkModule } from '@zlink-systems/nestjs';
import {
  BINGO_SAMPLE_CONFIG,
  createBingoConfigurationModule
} from '../Configuration/sample-config';
import { SampleNames } from '../Configuration/sample-names';
import { bingoLocationOptions, createBingoLocationStore } from '../Configuration/location-store';
import { createBingoRelocationStore } from '../Configuration/relocation-store';
import { MatchmakingReadinessHandler } from '../Configuration/matchmaking-readiness-handler';
import { BingoMatchReservationStore } from './bingo-match-reservation-store';
import { BingoMatchmaker, BingoMatchmakerIdleTimer } from './bingo-matchmaker';
import type { BingoSampleConfig } from '../Configuration/sample-config';

function createBingoMatchmakingModule() {
  class BingoMatchmakingModule {}
  const configuration = createBingoConfigurationModule([
    'matchmakingEndpoint',
    'nodeId',
    'redisEndpoint',
    'redisKeyPrefix',
    'logDir'
  ]);
  zlinkModule(__dirname, {
    imports: [
      configuration,
      ZLinkModule.forRootFactory({
        imports: [configuration],
        inject: [BINGO_SAMPLE_CONFIG],
        useFactory: (config: BingoSampleConfig) => {
          const builder = zlinkFramework();
          builder.configureDispatch().messageFlow(config.diagnosticsLevel);
          builder.addLocationStore(createBingoLocationStore(config));
          builder.addRelocationStore(createBingoRelocationStore(config));
          bingoLocationOptions(builder.configureLocations());
          builder
            .addRouteMesh(SampleNames.matchmakingMeshName)
            .setRoutingIdPrefix('matchmaking')
            .listen(config.matchmakingEndpoint)
            .objects()
            .server()
            .addInstanceSpotFactory(SampleNames.matchmakerSpotType, BingoMatchmaker, (factory) =>
              factory.recreateOnRelocation()
            );
          return builder.build();
        }
      })
    ],
    providers: [
      BingoMatchReservationStore,
      BingoMatchmaker,
      BingoMatchmakerIdleTimer,
      MatchmakingReadinessHandler
    ]
  })(BingoMatchmakingModule);
  return BingoMatchmakingModule;
}

export { createBingoMatchmakingModule };
