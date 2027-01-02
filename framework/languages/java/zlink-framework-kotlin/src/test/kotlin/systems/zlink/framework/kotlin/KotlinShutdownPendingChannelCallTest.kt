package systems.zlink.framework.kotlin

import java.net.InetAddress
import java.net.ServerSocket
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.actors.ZLinkActor
import systems.zlink.framework.actors.ZLinkActorContext
import systems.zlink.framework.actors.ZLinkActorFactory
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind
import systems.zlink.framework.errors.ZLinkFrameworkException
import systems.zlink.framework.handlers.ZLinkHandlerGroup
import systems.zlink.framework.monitoring.ZLinkListenerKind
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository
import systems.zlink.framework.spots.ZLinkEntrySpot
import systems.zlink.framework.spots.ZLinkEntrySpotContext

/** Host relocation spec §14 for an Actor coroutine waiting for ClientServer calls. */
@Execution(ExecutionMode.SAME_THREAD)
class KotlinShutdownPendingChannelCallTest {
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun drainEndsTheUnsentOrderAnActorCoroutineWaitsFor() = runBlocking {
        // The listener accepts the TCP connection and never answers the handshake.
        ServerSocket(0, 16, InetAddress.getLoopbackAddress()).use { silent ->
            val result =
                shutdownWhileWaiting("tcp://127.0.0.1:${silent.localPort}") {
                    it.sendToChannel("orders", Order()).await()
                }
            assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome())
            assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason())
        }
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun deadlineEndsTheSentRequestAnActorCoroutineWaitsFor() = runBlocking {
        val options = DefaultZLinkFrameworkOptions()
        options.addHandlersFromPackageOf(HoldOrderHandler::class.java)
        options
            .addClientServerChannel("orders")
            .server()
            .setBindHost("127.0.0.1")
            .addHandlerGroup("pending-order")
            .listen()
        ZLinkFrameworkRuntimeTestAccess.start(options).use { server ->
            val endpoint =
                server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "orders").endpoint()
            try {
                val result =
                    shutdownWhileWaiting(endpoint, HoldOrderHandler.received) {
                        it.requestToChannel<OrderReply>("orders", Order())
                            .timeout(Duration.ofSeconds(30))
                            .await()
                    }
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome())
                assertEquals(ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason())
            } finally {
                HoldOrderHandler.release.complete(Unit)
            }
        }
    }

    private suspend fun shutdownWhileWaiting(
        endpoint: String,
        received: CompletableDeferred<Unit>? = null,
        call: suspend (ZLinkKotlinClient) -> Unit,
    ) =
        withTimeout(20000) {
            val options = DefaultZLinkFrameworkOptions()
            options.addLocationStore(ZLinkInMemoryLocationRepository())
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
            options.addClientServerChannel("orders").client().connect(endpoint)
            ZLinkFrameworkRuntimeTestAccess.start(options).use { host ->
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(host)
                val suspended = CompletableDeferred<Unit>()
                val ended = CompletableDeferred<Throwable?>()
                val escape = CompletableDeferred<Unit>()
                val client = host.client().kotlin()
                waitForCall = {
                    // Observe the sent request's own terminal even if the actor Job is
                    // cancelled first at the deadline (Host relocation §14).
                    withContext(NonCancellable) {
                        val pending =
                            async(start = CoroutineStart.UNDISPATCHED) {
                                runCatching { call(client) }.exceptionOrNull()
                            }
                        escape.invokeOnCompletion { pending.cancel() }
                        suspended.complete(Unit)
                        ended.complete(pending.await())
                        Unit
                    }
                }
                try {
                    host.actorManager().kotlin().getOrCreate("one", "player").await()
                    host.actorClient().kotlin().sendToActor("one", SendOrder()).await()
                    suspended.await()
                    received?.await()
                    assertFalse(ended.isCompleted)
                    val result = host.shutdown(Duration.ofSeconds(1)).await()
                    val failure = ended.await() as? ZLinkFrameworkException
                    assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failure?.kind())
                    result
                } finally {
                    escape.complete(Unit)
                }
            }
        }

    data class OrderReply(val value: Int = 0)

    @ZLinkHandlerGroup("pending-order")
    class HoldOrderHandler : ZLinkSuspendingRequestHandler<Order, OrderReply> {
        override suspend fun handle(request: Order, context: ZLinkMessageContext): OrderReply {
            received.complete(Unit)
            release.await()
            return OrderReply(request.value)
        }

        companion object {
            val received = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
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
        ) = waitForCall()
    }

    private companion object {
        lateinit var waitForCall: suspend () -> Unit
    }
}
