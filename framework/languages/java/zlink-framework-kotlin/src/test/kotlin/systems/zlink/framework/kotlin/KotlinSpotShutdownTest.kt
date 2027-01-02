package systems.zlink.framework.kotlin

import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.future.await
import kotlinx.coroutines.future.future
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import systems.zlink.contracts.core.RoutingId
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.actors.ZLinkActor
import systems.zlink.framework.actors.ZLinkActorContext
import systems.zlink.framework.actors.ZLinkActorFactory
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository
import systems.zlink.framework.spots.ZLinkEntrySpotContext
import systems.zlink.framework.spots.ZLinkInstanceSpotContext
import systems.zlink.framework.spots.ZLinkSpotClosingContext
import systems.zlink.framework.spots.ZLinkTimerTick

class KotlinSpotShutdownTest {
    enum class Kind {
        ACTOR,
        INITIALIZE,
        HANDLER,
        TIMER,
        WORKER,
    }

    @ParameterizedTest
    @EnumSource(Kind::class)
    fun deadlineCancelsApplicationBeforeClosing(kind: Kind) {
        val id = UUID.randomUUID().toString()
        val options = DefaultZLinkFrameworkOptions()
        options.addLocationStore(ZLinkInMemoryLocationRepository())
        val node = options.addRouteMesh("shutdown")
        node.listen("inproc://shutdown-$id").setRoutingId(RoutingId.from(id))
        node.objects().server().addInstanceSpotFactory("held", HeldSpot::class.java) {
            it.disableRelocation()
        }
        if (kind == Kind.ACTOR) {
            node.objects().server().addEntrySpot(Entry::class.java).addActorFactory(
                "player",
                Player::class.java,
                Factory::class.java,
            ) {
                it.disableRelocation()
            }
        }
        probe = Probe(kind)
        ZLinkFrameworkRuntimeTestAccess.start(options).use { runtime ->
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime)
            if (kind == Kind.ACTOR) {
                runtime
                    .actorManager()
                    .create("one", "player")
                    .submit()
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS)
                runtime
                    .actorClient()
                    .sendToActor("one", Start(kind.name))
                    .submit()
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS)
            } else {
                val sent =
                    runtime
                        .route()
                        .sendToSpot(id, Start(kind.name))
                        .instanceSpot("held")
                        .inMesh("shutdown")
                        .submit()
                        .toCompletableFuture()
                if (kind != Kind.INITIALIZE) sent.get(10, TimeUnit.SECONDS)
            }
            val job = probe.entered.get(10, TimeUnit.SECONDS)
            val stop = runtime.shutdown(Duration.ofMillis(300)).toCompletableFuture()
            try {
                probe.cancelled.get(5, TimeUnit.SECONDS)
                assertEquals("DEADLINE_EXCEEDED", stop.get(5, TimeUnit.SECONDS).reason().name)
                assertEquals(kind != Kind.INITIALIZE, probe.closingEntered.isDone)
                assertEquals(kind != Kind.INITIALIZE, probe.closed.isDone)
            } finally {
                job.cancel()
            }
        }
    }

    class Player(private val actorContext: ZLinkActorContext) : ZLinkActor {
        override fun context() = actorContext
    }

    class Factory : ZLinkActorFactory {
        override fun create(context: ZLinkActorContext) =
            CompletableFuture.completedFuture<ZLinkActor>(Player(context))
    }

    class Entry(override val context: ZLinkEntrySpotContext) : ZLinkSuspendingEntrySpot<Player>() {
        override fun configure() {
            context.handlers().addHandler(ActorHandler::class.java)
        }

        override suspend fun onJoinedActorSuspending(actor: Player) {}

        override suspend fun onLeaveActorSuspending(actor: Player) {}

        override suspend fun onClosingSuspending(context: ZLinkSpotClosingContext) = probe.closing()
    }

    class ActorHandler : ZLinkSuspendingEntrySpotActorSendHandler<Entry, Player, Start> {
        override suspend fun handle(
            entrySpot: Entry,
            actor: Player,
            context: ZLinkMessageContext,
            message: Start,
        ) = probe.hold()
    }

    class HeldSpot(override val context: ZLinkInstanceSpotContext) : ZLinkSuspendingInstanceSpot() {
        override fun configure() {
            context.handlers().addPacket<StartHandler>()
        }

        override suspend fun onInitializeSuspending() {
            if (probe.kind == Kind.INITIALIZE) probe.hold()
        }

        override suspend fun onClosingSuspending(context: ZLinkSpotClosingContext) = probe.closing()
    }

    data class Start(val name: String)

    class StartHandler : ZLinkSuspendingSpotPacketHandler<HeldSpot, Start> {
        override suspend fun handle(spot: HeldSpot, message: Start) {
            when (Kind.valueOf(message.name)) {
                Kind.ACTOR,
                Kind.INITIALIZE -> error("Unexpected handler")
                Kind.HANDLER -> probe.hold()
                Kind.TIMER ->
                    spot.context
                        .addTimer("hold", Duration.ofMillis(50), Timer::class.java, null)
                        .await()
                Kind.WORKER ->
                    spot.context
                        .runIoWorker<Unit> { signal ->
                            CoroutineScope(Dispatchers.Default).future {
                                val worker = coroutineContext.job
                                launch {
                                    while (!signal.isCancellationRequested) delay(5)
                                    worker.cancel()
                                }
                                probe.hold()
                            }
                        }
                        .submit()
            }
        }
    }

    class Timer : ZLinkSuspendingSpotTimerHandler<HeldSpot> {
        override suspend fun handle(spot: HeldSpot, tick: ZLinkTimerTick) = probe.hold()
    }

    private class Probe(val kind: Kind) {
        suspend fun closing() {
            closingEntered.complete(Unit)
            currentCoroutineContext().ensureActive()
            check(cancelled.isDone)
            closed.complete(Unit)
        }

        val entered = CompletableFuture<kotlinx.coroutines.Job>()
        val cancelled = CompletableFuture<Unit>()
        val closingEntered = CompletableFuture<Unit>()
        val closed = CompletableFuture<Unit>()

        suspend fun hold() {
            entered.complete(currentCoroutineContext().job)
            try {
                awaitCancellation()
            } finally {
                cancelled.complete(Unit)
            }
        }
    }

    private companion object {
        lateinit var probe: Probe
    }
}
