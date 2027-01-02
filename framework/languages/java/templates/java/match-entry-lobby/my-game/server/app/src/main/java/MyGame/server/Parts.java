package MyGame.server;

import MyGame.*;
import MyGame.match.*;
import MyGame.session.GameSession;

import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.monitoring.ZLinkListenerKind;

final class Parts {
    private Parts() {}

    static void match(
            ZLinkFrameworkOptions options,
            StartupSummary startup,
            String host,
            int port,
            int roomCapacity) {
        if (roomCapacity <= 0) {
            throw new IllegalArgumentException("Positive room capacity required");
        }
        startup.addRole("match", ZLinkListenerKind.ROUTE_MESH, Names.MESH);
        options.addHandlersFromPackageOf(Room.class);
        options.addRouteMesh(Names.MESH)
                .listen("tcp://" + host + ":" + port)
                .setRoutingIdPrefix(startup.nodeId())
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addSpotFactory(
                        Names.ROOM,
                        Room.class,
                        b ->
                                b.stableTypeLimit(roomCapacity)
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
    }

    static void matchCalls(
            ZLinkFrameworkOptions options, StartupSummary startup, String host, int port) {
        startup.addRole("match-calls", ZLinkListenerKind.ROUTE_MESH, Names.MESH);
        options.addRouteMesh(Names.MESH)
                .listen("tcp://" + host + ":" + port)
                .setRoutingIdPrefix(startup.nodeId())
                .objects()
                .client();
    }

    static void players(ZLinkFrameworkOptions options, StartupSummary startup, String bind) {
        startup.addRole("players", ZLinkListenerKind.STREAM, Names.STREAM);
        options.addStreamNode(Names.STREAM)
                .bind(bind)
                .enableActorDispatch()
                .registerSession(GameSession.class);
    }
}
