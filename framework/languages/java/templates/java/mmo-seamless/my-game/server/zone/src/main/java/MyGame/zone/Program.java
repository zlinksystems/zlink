package MyGame.zone;

import MyGame.*;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import systems.zlink.framework.locations.etcd.*;
import systems.zlink.framework.spring.*;

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
public class Program {
    @Bean
    public ZLinkFrameworkConfigurer framework(NodeConfig config, ZLinkEtcdLocationStore locations) {
        return options -> {
            if (config.zoneCapacity() <= 0)
                throw new IllegalArgumentException("Zone capacity must be positive");
            Hosting.configure(options, locations);
            options.addHandlersFromPackageOf(Program.class);
            var mesh =
                    options.addRouteMesh(Names.MESH)
                            .listen(config.meshEndpoint())
                            .setRoutingIdPrefix(config.id());
            mesh.objects()
                    .server()
                    .addEntrySpot(Entry.class)
                    .addSpotFactory(
                            Names.ZONE,
                            Zone.class,
                            b ->
                                    b.stableTypeLimit(config.zoneCapacity())
                                            .executionMode(
                                                    systems.zlink.framework.configuration
                                                            .ZLinkUserSpotExecutionMode.SPOT_WIDE)
                                            .preserveStateWith(ZoneTransfer.class))
                    .addActorFactory(
                            Names.PLAYER,
                            Player.class,
                            PlayerFactory.class,
                            b -> b.preserveStateWith(PlayerTransfer.class));
            mesh.channelName(Names.BORDER).server();
        };
    }

    public static void main(String[] args) throws Exception {
        Hosting.run(Program.class, args);
    }
}
