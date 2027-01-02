package MyGame.server

import MyGame.*
import systems.zlink.framework.configuration.ZLinkFrameworkOptions
import systems.zlink.framework.kotlin.registerSession
import systems.zlink.framework.monitoring.ZLinkListenerKind

internal object Parts {
    fun rooms(options: ZLinkFrameworkOptions, startup: StartupSummary, host: String, port: Int) {
        startup.addRole("rooms", ZLinkListenerKind.ROUTE_MESH, Names.GAME_MESH)
        options.addRouteMesh(Names.GAME_MESH).listen("tcp://$host:$port").objects().server()
    }

    fun roomCalls(
        options: ZLinkFrameworkOptions,
        startup: StartupSummary,
        host: String,
        port: Int,
    ) {
        startup.addRole("room-calls", ZLinkListenerKind.ROUTE_MESH, Names.GAME_MESH)
        options.addRouteMesh(Names.GAME_MESH).listen("tcp://$host:$port").objects().client()
    }

    fun players(options: ZLinkFrameworkOptions, startup: StartupSummary, bind: String) {
        startup.addRole("players", ZLinkListenerKind.STREAM, Names.PLAYERS_STREAM)
        options
            .addStreamNode(Names.PLAYERS_STREAM)
            .bind(bind)
            .enableActorDispatch()
            .registerSession<PlayerSession>()
    }

    fun api(options: ZLinkFrameworkOptions, startup: StartupSummary, host: String, port: Int) {
        startup.addRole("api", ZLinkListenerKind.CLIENT_SERVER, Names.API_CHANNEL)
        options
            .addClientServerChannel(Names.API_CHANNEL)
            .server()
            .listen(port)
            .setBindHost(host)
            .setAdvertiseHost(host)
            .addRequestHandler(
                PingHandler::class.java,
                PingRequest::class.java,
                PingResponse::class.java,
            )
    }

    fun apiCalls(options: ZLinkFrameworkOptions, startup: StartupSummary) {
        startup.addRole("api-calls")
        options.addClientServerChannel(Names.API_CHANNEL).client()
    }
}
