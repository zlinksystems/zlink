package MyGame.server

import MyGame.*
import MyGame.match.*
import MyGame.session.GameSession
import systems.zlink.framework.configuration.ZLinkFrameworkOptions
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.monitoring.ZLinkListenerKind

internal object Parts {
    fun match(
        options: ZLinkFrameworkOptions,
        startup: StartupSummary,
        host: String,
        port: Int,
        roomCapacity: Int,
    ) {
        require(roomCapacity > 0) { "Positive room capacity required" }
        startup.addRole("match", ZLinkListenerKind.ROUTE_MESH, Names.MESH)
        options.addHandlersFromPackageOf<Room>()
        options
            .addRouteMesh(Names.MESH)
            .listen("tcp://$host:$port")
            .setRoutingIdPrefix(startup.nodeId)
            .objects()
            .server()
            .addEntrySpot<Entry>()
            .addSpotFactory<Room>(Names.ROOM) {
                stableTypeLimit(roomCapacity)
                executionMode(ZLinkUserSpotExecutionMode.SPOT_WIDE)
                preserveStateWith<Room, RoomTransfer>()
            }
            .addSpotFactory<Matchmaking>(Names.MATCHMAKING) {
                stableTypeLimit(Game.MATCHMAKING_CAPACITY)
                executionMode(ZLinkUserSpotExecutionMode.SPOT_WIDE)
                preserveStateWith<Matchmaking, MatchmakingTransfer>()
            }
            .addActorFactory<Player, PlayerFactory>(Names.PLAYER) {
                preserveStateWith<Player, PlayerTransfer>()
            }
    }

    fun matchCalls(
        options: ZLinkFrameworkOptions,
        startup: StartupSummary,
        host: String,
        port: Int,
    ) {
        startup.addRole("match-calls", ZLinkListenerKind.ROUTE_MESH, Names.MESH)
        options
            .addRouteMesh(Names.MESH)
            .listen("tcp://$host:$port")
            .setRoutingIdPrefix(startup.nodeId)
            .objects()
            .client()
    }

    fun players(options: ZLinkFrameworkOptions, startup: StartupSummary, bind: String) {
        startup.addRole("players", ZLinkListenerKind.STREAM, Names.STREAM)
        options
            .addStreamNode(Names.STREAM)
            .bind(bind)
            .enableActorDispatch()
            .registerSession<GameSession>()
    }
}
