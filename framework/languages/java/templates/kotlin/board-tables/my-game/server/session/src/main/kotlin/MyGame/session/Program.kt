package MyGame.session

import MyGame.*
import java.util.UUID
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.context.annotation.Bean
import systems.zlink.framework.actors.*
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind
import systems.zlink.framework.errors.ZLinkFrameworkException
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.locations.redis.*
import systems.zlink.framework.messaging.ZLinkMessage
import systems.zlink.framework.spring.*
import systems.zlink.framework.streams.*

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
class Program {
    @Bean
    fun framework(
        config: NodeConfig,
        locations: ZLinkRedisLocationStore,
        relocations: ZLinkRedisRelocationStore,
    ) = ZLinkFrameworkConfigurer { options ->
        configure(options, locations, relocations)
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

private val CLIENT_PACKETS =
    setOf(
        JoinTableRequest::class.java.simpleName,
        FindMatch::class.java.simpleName,
        CancelMatch::class.java.simpleName,
        TableViewRequest::class.java.simpleName,
        StartHandRequest::class.java.simpleName,
        BetRequest::class.java.simpleName,
        SessionInfoRequest::class.java.simpleName,
    )

class GameSession(private val session: ZLinkSessionContext, private val actors: ZLinkActorManager) :
    ZLinkSuspendingSession() {
    override fun context() = session

    override suspend fun onDispatchSuspending(
        dispatch: ZLinkSessionDispatchContext,
        payload: ZLinkMessage,
    ) {
        if (dispatch.packetName() !in CLIENT_PACKETS) {
            session.client().kotlin().send(ActionRejected(Rules.PACKET_NOT_ALLOWED, 0)).await()
            return
        }

        if (dispatch.packetName() == SessionInfoRequest::class.java.simpleName) {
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
            return
        }

        try {
            val actor =
                when (dispatch.packetName()) {
                    JoinTableRequest::class.java.simpleName -> {
                        val request = payload.decode<JoinTableRequest>()
                        require(request.playerId.isNotBlank() && request.tableId.isNotBlank())
                        bind(request.playerId)
                    }
                    FindMatch::class.java.simpleName ->
                        session.actors().bound().singleOrNull()
                            ?: bind("player-${UUID.randomUUID()}")
                    else -> session.actors().bound().single()
                }
            actor.kotlin().relay(dispatch, payload).await()
        } catch (failure: ZLinkFrameworkException) {
            if (failure.kind() != ZLinkFrameworkErrorKind.UNAVAILABLE) throw failure

            LOG.warn("Player Actor is unavailable for {}", dispatch.packetName(), failure)
            val rejection = ActionRejected(Rules.ACTOR_UNAVAILABLE, 0)
            val client = session.client().kotlin()
            if (dispatch.canReply()) client.reply(rejection).await()
            else client.send(rejection).await()
        }
    }

    private suspend fun bind(playerId: String): ZLinkSessionActor {
        val result =
            actors
                .kotlin()
                .getOrCreate(playerId, Names.PLAYER)
                .inMesh(Names.MESH)
                .request(ZLinkMessage.empty())
                .await()
        val actor =
            when (result) {
                is ZLinkActorCreateResult.Created -> result.actor
                is ZLinkActorCreateResult.Existing -> result.actor
                is ZLinkActorCreateResult.Rejected -> error("Actor creation rejected: $result")
            }
        return session.actors().bindOrGet(actor).await()
    }

    private companion object {
        val LOG = LoggerFactory.getLogger(GameSession::class.java)
    }
}
