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
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.spots.ZLinkInstanceSpotContext
import systems.zlink.framework.spots.ZLinkSpotClosingContext
import systems.zlink.framework.spots.ZLinkTimerTick

class KotlinSpotShutdownTest {
    enum class Kind {
        HANDLER,
        TIMER,
        WORKER,
    }

    @ParameterizedTest
    @EnumSource(Kind::class)
    fun deadlineCancelsApplicationBeforeClosing(kind: Kind) {
        val id = UUID.randomUUID().toString()
        val options = DefaultZLinkFrameworkOptions()
        options.addLocationStore(ZLinkInMemoryLocationStore())
        val node = options.addRouteMesh("shutdown")
        node.listen("inproc://shutdown-$id").setRoutingId(RoutingId.from(id))
        node.objects().server().addInstanceSpotFactory("held", HeldSpot::class.java) {
            it.disableRelocation()
        }
        probe = Probe()
        ZLinkFrameworkRuntimeTestAccess.start(options).use { runtime ->
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime)
            runtime
                .route()
                .sendToSpot(id, Start(kind.name))
                .instanceSpot("held")
                .inMesh("shutdown")
                .submit()
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS)
            val job = probe.entered.get(10, TimeUnit.SECONDS)
            val stop = runtime.shutdown(Duration.ofMillis(300)).toCompletableFuture()
            try {
                probe.cancelled.get(5, TimeUnit.SECONDS)
                assertEquals("DEADLINE_EXCEEDED", stop.get(5, TimeUnit.SECONDS).reason().name)
                assertEquals(true, probe.closed.isDone)
            } finally {
                job.cancel()
            }
        }
    }

    class HeldSpot(override val context: ZLinkInstanceSpotContext) : ZLinkSuspendingInstanceSpot() {
        override fun configure() {
            context.handlers().addPacket<StartHandler>()
        }

        override suspend fun onClosingSuspending(context: ZLinkSpotClosingContext) {
            currentCoroutineContext().ensureActive()
            check(probe.cancelled.isDone)
            probe.closed.complete(Unit)
        }
    }

    data class Start(val name: String)

    class StartHandler : ZLinkSuspendingSpotPacketHandler<HeldSpot, Start> {
        override suspend fun handle(spot: HeldSpot, message: Start) {
            when (Kind.valueOf(message.name)) {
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

    private class Probe {
        val entered = CompletableFuture<kotlinx.coroutines.Job>()
        val cancelled = CompletableFuture<Unit>()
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
