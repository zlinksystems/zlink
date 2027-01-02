package MyGame.server;

import MyGame.*;

import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.monitoring.ZLinkListenerKind;

final class Parts {
    private Parts() {}

    static void rooms(
            ZLinkFrameworkOptions options, StartupSummary startup, String host, int port) {
        startup.addRole("rooms", ZLinkListenerKind.ROUTE_MESH, Names.GAME_MESH);
        options.addRouteMesh(Names.GAME_MESH)
                .listen("tcp://" + host + ":" + port)
                .objects()
                .server();
    }

    static void roomCalls(
            ZLinkFrameworkOptions options, StartupSummary startup, String host, int port) {
        startup.addRole("room-calls", ZLinkListenerKind.ROUTE_MESH, Names.GAME_MESH);
        options.addRouteMesh(Names.GAME_MESH)
                .listen("tcp://" + host + ":" + port)
                .objects()
                .client();
    }

    static void players(ZLinkFrameworkOptions options, StartupSummary startup, String bind) {
        startup.addRole("players", ZLinkListenerKind.STREAM, Names.PLAYERS_STREAM);
        options.addStreamNode(Names.PLAYERS_STREAM)
                .bind(bind)
                .enableActorDispatch()
                .registerSession(PlayerSession.class);
    }

    static void api(ZLinkFrameworkOptions options, StartupSummary startup, String host, int port) {
        startup.addRole("api", ZLinkListenerKind.CLIENT_SERVER, Names.API_CHANNEL);
        options.addClientServerChannel(Names.API_CHANNEL)
                .server()
                .listen(port)
                .setBindHost(host)
                .setAdvertiseHost(host)
                .addRequestHandler(PingHandler.class, PingRequest.class, PingResponse.class);
    }

    static void apiCalls(ZLinkFrameworkOptions options, StartupSummary startup) {
        startup.addRole("api-calls", null, null);
        options.addClientServerChannel(Names.API_CHANNEL).client();
    }
}
