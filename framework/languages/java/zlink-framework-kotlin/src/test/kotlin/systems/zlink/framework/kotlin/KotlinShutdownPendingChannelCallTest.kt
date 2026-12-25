package systems.zlink.framework.kotlin

import java.net.InetAddress
import java.net.ServerSocket
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.actors.ZLinkActor
import systems.zlink.framework.actors.ZLinkActorContext
import systems.zlink.framework.actors.ZLinkActorFactory
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind
import systems.zlink.framework.errors.ZLinkFrameworkException
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.spots.ZLinkEntrySpot
import systems.zlink.framework.spots.ZLinkEntrySpotContext

/** Host relocation spec §14 for an Actor coroutine suspended in a ClientServer send. */
class KotlinShutdownPendingChannelCallTest {
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun deadlineEndsTheSendAnActorCoroutineWaitsFor() = runBlocking {
        // The listener accepts the TCP connection and never answers the handshake.
        ServerSocket(0, 16, InetAddress.getLoopbackAddress()).use { silent ->
            val options = DefaultZLinkFrameworkOptions()
            options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1))
            options.addLocationStore(ZLinkInMemoryLocationStore())
            val mesh = options.addRouteMesh("kotlin-pending-call")
            mesh.listen("tcp://127.0.0.1:0")
            mesh.objects().server().addEntrySpot(Entry::class.java)
            mesh.objects().server().addActorFactory(
                "player",
                Player::class.java,
                Factory::class.java,
            ) {
                it.disableRelocation()
            }
            options
                .addClientServerChannel("orders")
                .client()
                .connect("tcp://127.0.0.1:${silent.localPort}")
            ZLinkFrameworkRuntimeTestAccess.start(options).use { host ->
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(host)
                client = host.client().kotlin()
                try {
                    withTimeout(20000) {
                        host.actorManager().kotlin().getOrCreate("one", "player").await()
                        host.actorClient().kotlin().sendToActor("one", SendOrder()).await()
                        suspended.await()

                        val result = host.shutdown(Duration.ofSeconds(1)).await()

                        val failure = ended.await() as? ZLinkFrameworkException
                        assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failure?.kind())
                        assertEquals(
                            ZLinkFrameworkTerminationOutcome.FORCE_STOPPED,
                            result.outcome(),
                        )
                    }
                } finally {
                    // Lets a host whose coroutine still waits end with this test.
                    escape.complete(Unit)
                }
            }
        }
    }

    data class SendOrder(val value: Int = 0)

    data class Order(val value: Int = 0)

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
            entryContext.handlers().addHandler(SendOrderHandler::class.java)
        }

        override fun onJoinedActor(actor: Player) = CompletableFuture.completedFuture<Void>(null)

        override fun onLeaveActor(actor: Player) = CompletableFuture.completedFuture<Void>(null)
    }

    class SendOrderHandler : ZLinkSuspendingEntrySpotActorSendHandler<Entry, Player, SendOrder> {
        override suspend fun handle(
            entrySpot: Entry,
            actor: Player,
            context: ZLinkMessageContext,
            message: SendOrder,
        ) = coroutineScope {
            // Undispatched, so that the send waits when the next line runs.
            val sent =
                async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { client.sendToChannel("orders", Order()).await() }
                        .exceptionOrNull()
                }
            escape.invokeOnCompletion { sent.cancel() }
            suspended.complete(Unit)
            ended.complete(sent.await())
            Unit
        }
    }

    private companion object {
        lateinit var client: ZLinkKotlinClient
        val suspended = CompletableDeferred<Unit>()
        val ended = CompletableDeferred<Throwable?>()
        val escape = CompletableDeferred<Unit>()
    }
}
