package MyGame.instance;

import MyGame.*;
import MyGame.admission.Entry;
import MyGame.admission.EntryActions;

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
            Hosting.configure(options, locations);
            options.addHandlersFromPackageOf(Program.class);
            options.addHandlersFromPackageOf(EntryActions.class);
            options.addRouteMesh(Names.MESH)
                    .listen(config.meshEndpoint())
                    .setRoutingIdPrefix(config.id())
                    .objects()
                    .server()
                    .addEntrySpot(Entry.class)
                    .addActorFactory(
                            Names.PLAYER,
                            Player.class,
                            PlayerFactory.class,
                            b -> b.preserveStateWith(PlayerTransfer.class))
                    .addSpotFactory(
                            Names.DUNGEON,
                            Dungeon.class,
                            b ->
                                    b.stableTypeLimit(config.dungeonCapacity())
                                            .executionMode(
                                                    systems.zlink.framework.configuration
                                                            .ZLinkUserSpotExecutionMode.SPOT_WIDE)
                                            .preserveStateWith(DungeonTransfer.class));
        };
    }

    public static void main(String[] args) throws Exception {
        Hosting.run(Program.class, args);
    }
}
