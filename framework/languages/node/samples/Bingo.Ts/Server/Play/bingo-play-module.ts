import { ZLinkModule, zlinkFramework, zlinkModule } from '@zlink-systems/nestjs';
import {
  ZLinkSpotRelocationCoordinationMode,
  ZLinkUserSpotExecutionMode
} from '@zlink-systems/framework';
import { PlayerActorFactory } from './Infrastructure/ZLink/Actors/player-actor-factory';
import { PlayerActorRelocationAdapter } from './Infrastructure/ZLink/Actors/player-actor-relocation-adapter';
import { BingoEntrySpot } from './Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot';
import { BingoRoomSpot } from './Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot';
import { BingoRoomRelocationAdapter } from './Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-relocation-adapter';
import { SampleNames } from '../Configuration/sample-names';
import {
  BINGO_SAMPLE_CONFIG,
  createBingoConfigurationModule
} from '../Configuration/sample-config';
import type { BingoSampleConfig } from '../Configuration/sample-config';
import { bingoLocationOptions, createBingoLocationStore } from '../Configuration/location-store';
import { createBingoRelocationStore } from '../Configuration/relocation-store';
import { bingoMeterProvider } from '../runtime-support';
import { RoomRouterReadinessHandler } from '../Configuration/room-router-readiness-handler';
function createBingoPlayModule() {
  class BingoPlayModule {}
  const configuration = createBingoConfigurationModule([
    'playSpotEndpoint',
    'playSpotPubSubEndpoint',
    'nodeId',
    'peerNodeId',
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
          builder.options({
            metrics: { meterProvider: bingoMeterProvider }
          });
          builder.setApplicationVersion(1n);
          builder.configureDispatch().messageFlow(config.diagnosticsLevel);
          builder.addLocationStore(createBingoLocationStore(config));
          builder.addRelocationStore(createBingoRelocationStore(config));
          bingoLocationOptions(builder.configureLocations());
          // --8<-- [start:doc-bingo-play-register]
          const mesh = builder
            .addRouteMesh(SampleNames.roomSpotNode)
            .setRoutingIdPrefix('play')
            .listen(config.playSpotEndpoint);
          const objectServer = mesh.objects().server();
          objectServer.addEntrySpot(BingoEntrySpot, SampleNames.playerActorType);
          // --8<-- [start:doc-execution-mode]
          // SpotWide is the default. Naming it here keeps the choice visible:
          // every callback of this room runs through one gate.
          objectServer.addSpotFactory(SampleNames.roomSpotType, BingoRoomSpot, (factory) =>
            factory
              .executionMode(ZLinkUserSpotExecutionMode.SpotWide)
              .relocationCoordinationMode(ZLinkSpotRelocationCoordinationMode.ApplicationSignaled)
              .preserveStateWith(BingoRoomRelocationAdapter)
          );
          // --8<-- [end:doc-execution-mode]
          objectServer.addActorFactory(SampleNames.playerActorType, PlayerActorFactory, (factory) =>
            factory.preserveStateWith(PlayerActorRelocationAdapter)
          );
          builder.addClientServerChannel(SampleNames.apiChannel).client();
          mesh.channel(SampleNames.roomRouteChannel).server();
          mesh.channel(SampleNames.roomRewardChannel).server();
          // --8<-- [end:doc-bingo-play-register]
          return builder.build();
        }
      })
    ],
    providers: [
      PlayerActorFactory,
      PlayerActorRelocationAdapter,
      BingoRoomRelocationAdapter,
      BingoEntrySpot,
      RoomRouterReadinessHandler
    ]
  })(BingoPlayModule);

  return BingoPlayModule;
}

export { createBingoPlayModule };
