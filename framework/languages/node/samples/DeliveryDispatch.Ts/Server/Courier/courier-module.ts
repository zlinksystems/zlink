import { ZLinkModule, zlinkFramework, zlinkModule } from '@zlink-systems/nestjs';
import { DeliveryDispatchNodeIds, SampleNames } from '../../Shared/Configuration/sample-names';
import { CourierActorDirectory, CourierActorFactory } from './courier-actor';
import { CourierEntrySpot } from './courier-entry-spot';
import {
  createDeliveryDispatchLocationStore,
  deliveryDispatchLocationOptions
} from '../Configuration/location-store';
import {
  DELIVERYDISPATCH_SAMPLE_CONFIG,
  createDeliveryDispatchConfigurationModule
} from '../Configuration/sample-config';
import type { DeliveryDispatchServerConfig } from '../Configuration/sample-config';

type CourierOptions = {
  courierId: string;
};

function createCourierActorNodeModule(options: CourierOptions) {
  class CourierActorNodeModule {}
  const directory = new CourierActorDirectory();
  const spotEndpointKey =
    options.courierId === 'courier-a'
      ? 'courierActorNode1SpotEndpoint'
      : 'courierActorNode2SpotEndpoint';
  const configuration = createDeliveryDispatchConfigurationModule([
    spotEndpointKey,
    'locationEndpoint',
    'locationNamespace',
    'logDir'
  ]);

  zlinkModule(__dirname, {
    imports: [
      configuration,
      ZLinkModule.forRootFactory({
        imports: [configuration],
        inject: [DELIVERYDISPATCH_SAMPLE_CONFIG],
        useFactory: (config: DeliveryDispatchServerConfig) => {
          const spotEndpoint = config[spotEndpointKey];
          const builder = zlinkFramework();
          builder.configureDispatch().messageFlow('normal');
          builder.addLocationStore(createDeliveryDispatchLocationStore(config));
          deliveryDispatchLocationOptions(builder.configureLocations());
          const nodeId =
            options.courierId === 'courier-a'
              ? DeliveryDispatchNodeIds.courierNode1
              : DeliveryDispatchNodeIds.courierNode2;
          // --8<-- [start:doc-dd-node-register]
          const mesh = builder
            .addRouteMesh(SampleNames.courierMeshName)
            .listen(spotEndpoint)
            .routingId(nodeId);
          const objectServer = mesh.objects().server();
          objectServer.addEntrySpot(CourierEntrySpot, SampleNames.courierActorType);
          objectServer.addActorFactory(
            SampleNames.courierActorType,
            CourierActorFactory,
            (factory) => factory.disableRelocation()
          );
          builder.addClientServerChannel(SampleNames.dispatchChannel).client();
          // --8<-- [end:doc-dd-node-register]
          return builder.build();
        }
      })
    ],
    providers: [
      { provide: CourierActorDirectory, useValue: directory },
      CourierActorFactory,
      CourierEntrySpot
    ]
  })(CourierActorNodeModule);

  return CourierActorNodeModule;
}

export { createCourierActorNodeModule };

export type { CourierOptions };
