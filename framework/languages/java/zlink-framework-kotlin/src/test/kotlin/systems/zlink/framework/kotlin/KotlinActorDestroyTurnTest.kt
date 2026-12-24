package systems.zlink.framework.kotlin

import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.actors.ZLinkActor
import systems.zlink.framework.actors.ZLinkActorContext
import systems.zlink.framework.actors.ZLinkActorCreateResult
import systems.zlink.framework.actors.ZLinkActorFactory
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind
import systems.zlink.framework.errors.ZLinkFrameworkException
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.spots.ZLinkEntrySpot
import systems.zlink.framework.spots.ZLinkEntrySpotContext
import systems.zlink.framework.spring.internal.runtime.ZLinkFrameworkLifecycle

class KotlinActorDestroyTurnTest {
    @Test
    // Bounds host startup and Serving, which run outside the scenario deadline.
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun getOrCreateAfterDestroyInTheSameHandlerIsRejected() = runBlocking {
        rejected = CompletableDeferred()
        val options = DefaultZLinkFrameworkOptions()
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1))
        options.addLocationStore(ZLinkInMemoryLocationStore())
        val mesh = options.addRouteMesh(MESH)
        mesh.listen("inproc://$MESH-${UUID.randomUUID()}")
        mesh.objects().server().addEntrySpot(Entry::class.java)
        mesh.objects().server().addActorFactory(
            ACTOR_TYPE,
            Player::class.java,
            Factory::class.java,
        ) {
            it.disableRelocation()
        }
        val host =
            ZLinkFrameworkLifecycle(
                options,
                ZLinkJavaBackendAdapterFactory(),
                ZLinkHandlerActivator.reflection(),
            )
        host.start()
        try {
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(host.runtimeBean())
            actors = host.actorManager().kotlin()
            withTimeout(20000) {
                val previous =
                    (actors.create(ACTOR, ACTOR_TYPE).await() as ZLinkActorCreateResult.Created)
                        .actor()
                host.actorClient().kotlin().sendToActor(ACTOR, DestroySelf()).await()
                val failure = rejected.await()
                assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, failure?.kind())
                val next =
                    (actors.getOrCreate(ACTOR, ACTOR_TYPE).await()
                            as ZLinkActorCreateResult.Created)
                        .actor()
                assertTrue(next.objectGeneration() > previous.objectGeneration())
            }
        } finally {
            host.stop()
        }
    }

    data class DestroySelf(val value: Int = 0)

    class Player(private val actorContext: ZLinkActorContext) : ZLinkActor {
        override fun context() = actorContext
    }

    class Factory : ZLinkActorFactory {
        override fun create(context: ZLinkActorContext): CompletionStage<ZLinkActor> =
            CompletableFuture.completedFuture(Player(context))
    }

    class Entry(private val entryContext: ZLinkEntrySpotContext) : ZLinkEntrySpot<Player> {
        override fun context() = entryContext

        override fun configure() {
            entryContext.handlers().addHandler(DestroySelfHandler::class.java)
        }

        override fun onJoinedActor(actor: Player) = CompletableFuture.completedFuture<Void>(null)

        override fun onLeaveActor(actor: Player) = CompletableFuture.completedFuture<Void>(null)
    }

    class DestroySelfHandler :
        ZLinkSuspendingEntrySpotActorSendHandler<Entry, Player, DestroySelf> {
        override suspend fun handle(
            entrySpot: Entry,
            actor: Player,
            context: ZLinkMessageContext,
            message: DestroySelf,
        ) {
            entrySpot.context().destroyActor(actor).await()
            // The coroutine resumes on another worker and still runs in this handler turn.
            yield()
            try {
                actors.getOrCreate(ACTOR, ACTOR_TYPE).await()
                rejected.complete(null)
            } catch (failure: ZLinkFrameworkException) {
                rejected.complete(failure)
            }
        }
    }

    companion object {
        private const val MESH = "kotlin-destroy-turn"
        private const val ACTOR = "destroy-self"
        private const val ACTOR_TYPE = "player"
        private lateinit var actors: ZLinkKotlinActorManager
        private var rejected = CompletableDeferred<ZLinkFrameworkException?>()
    }
}
