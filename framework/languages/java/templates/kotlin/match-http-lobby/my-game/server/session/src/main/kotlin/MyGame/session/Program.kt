package MyGame.session

import MyGame.*
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.context.annotation.Bean
import systems.zlink.framework.actors.*
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.locations.etcd.*
import systems.zlink.framework.messaging.ZLinkMessage
import systems.zlink.framework.spring.*
import systems.zlink.framework.streams.*

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
class Program {
    @Bean
    fun framework(config: NodeConfig, locations: ZLinkEtcdLocationStore) =
        ZLinkFrameworkConfigurer { options ->
            configure(options, locations)
            options
                .addRouteMesh(Names.MESH)
                .listen(config.meshEndpoint)
                .setRoutingIdPrefix(config.id)
                .objects()
                .client()
            options
                .addStreamNode(Names.STREAM)
                .bind(requireNotNull(config.streamEndpoint))
                .enableActorDispatch()
                .registerSession<GameSession>()
        }
}

fun main(args: Array<String>) = runNode(Program::class.java, args)

class GameSession(private val session: ZLinkSessionContext, private val actors: ZLinkActorManager) :
    ZLinkSuspendingSession() {
    override fun context() = session

    private val clientPackets =
        setOf(
            JoinRoomRequest::class.java.simpleName,
            RoomViewRequest::class.java.simpleName,
            MoveRequest::class.java.simpleName,
            ShootRequest::class.java.simpleName,
            SessionInfoRequest::class.java.simpleName,
        )

    override suspend fun onErrorSuspending(error: ZLinkStreamError) {
        error("Stream error: $error")
    }

    override suspend fun onDispatchSuspending(
        dispatch: ZLinkSessionDispatchContext,
        payload: ZLinkMessage,
    ) {
        val packetName = dispatch.packetName()
        if (packetName !in clientPackets) {
            session.client().kotlin().send(ActionRejected(Rules.PACKET_NOT_ALLOWED, 0)).await()
            return
        }
        when (packetName) {
            SessionInfoRequest::class.java.simpleName -> {
                val actor = session.actors().bound().single()
                session
                    .client()
                    .kotlin()
                    .reply(
                        SessionInfo(
                            session.sessionId(),
                            actor.actorId(),
                            actor.ref().objectGeneration(),
                        )
                    )
                    .await()
            }
            JoinRoomRequest::class.java.simpleName -> {
                val request = payload.decode<JoinRoomRequest>()
                require(request.playerId.isNotBlank() && request.roomId.isNotBlank())
                val result =
                    actors
                        .kotlin()
                        .getOrCreate(request.playerId, Names.PLAYER)
                        .inMesh(Names.MESH)
                        .request(ZLinkMessage.empty())
                        .await()
                val actor =
                    when (result) {
                        is ZLinkActorCreateResult.Created -> result.actor
                        is ZLinkActorCreateResult.Existing -> result.actor
                        is ZLinkActorCreateResult.Rejected ->
                            error("Actor creation rejected: $result")
                    }
                session.actors().bindOrGet(actor).await().kotlin().relay(dispatch, payload).await()
            }
            else -> session.actors().bound().single().kotlin().relay(dispatch, payload).await()
        }
    }
}
