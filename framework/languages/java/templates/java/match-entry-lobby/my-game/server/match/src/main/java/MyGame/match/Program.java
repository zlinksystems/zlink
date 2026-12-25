package MyGame.match;

import MyGame.*;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.locations.etcd.*;
import systems.zlink.framework.spring.*;

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
public class Program {
    @Bean
    public ZLinkFrameworkConfigurer framework(NodeConfig config, ZLinkEtcdLocationStore locations) {
        return options -> {
            if (config.roomCapacity() <= 0)
                throw new IllegalArgumentException("Positive room capacity required");
            Hosting.configure(options, locations);
            options.addHandlersFromPackageOf(Program.class);
            options.addRouteMesh(Names.MESH)
                    .listen(config.meshEndpoint())
                    .setRoutingIdPrefix(config.id())
                    .objects()
                    .server()
                    .addEntrySpot(Entry.class)
                    .addSpotFactory(
                            Names.ROOM,
                            Room.class,
                            b ->
                                    b.stableTypeLimit(config.roomCapacity())
                                            .executionMode(ZLinkUserSpotExecutionMode.SPOT_WIDE)
                                            .preserveStateWith(RoomTransfer.class))
                    .addSpotFactory(
                            Names.MATCHMAKING,
                            Matchmaking.class,
                            b ->
                                    b.stableTypeLimit(Rules.MATCHMAKING_CAPACITY)
                                            .executionMode(ZLinkUserSpotExecutionMode.SPOT_WIDE)
                                            .preserveStateWith(MatchmakingTransfer.class))
                    .addActorFactory(
                            Names.PLAYER,
                            Player.class,
                            PlayerFactory.class,
                            b -> b.preserveStateWith(PlayerTransfer.class));
        };
    }

    public static void main(String[] args) throws Exception {
        Hosting.run(Program.class, args);
    }
}
