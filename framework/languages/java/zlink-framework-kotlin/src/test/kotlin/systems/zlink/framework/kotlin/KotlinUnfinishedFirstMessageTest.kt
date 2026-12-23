package systems.zlink.framework.kotlin

import java.time.Duration
import java.util.Optional
import java.util.concurrent.CopyOnWriteArrayList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.contracts.core.RoutingId
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind
import systems.zlink.framework.errors.ZLinkFrameworkException
import systems.zlink.framework.locations.ZLinkPlacementObjectKind
import systems.zlink.framework.runtime.locations.ZLinkEndedOwnerFixture
import systems.zlink.framework.spots.ZLinkInstanceSpotContext

/** Kotlin runs on the Java runtime, so one case shows that its calls reach the same release. */
class KotlinUnfinishedFirstMessageTest {
    @Test
    fun suspendingInstanceIntentCreatesTheIdOfAnEndedHostAgain() {
        runBlocking {
            handled.clear()
            val fixture = ZLinkEndedOwnerFixture()
            val ended =
                fixture.ended(
                    ZLinkPlacementObjectKind.INSTANCE_SPOT,
                    SPOT_ID,
                    RoutingId.from("kotlin-ended-host"),
                    Optional.of("old-message"),
                )
            fixture
                .start(RoutingId.from("kotlin-next-host")) { mesh ->
                    mesh.objects().server().addInstanceSpotFactory(
                        ZLinkEndedOwnerFixture.TYPE,
                        Instance::class.java,
                    ) { factory ->
                        factory.recreateOnRelocation()
                    }
                }
                .use { host ->
                    val outbound = host.route().kotlin()
                    suspend fun request(value: String): Long =
                        outbound
                            .requestToSpot(SPOT_ID, Probe(value), Long::class)
                            .instanceSpot(ZLinkEndedOwnerFixture.TYPE)
                            .inMesh(ZLinkEndedOwnerFixture.MESH)
                            .timeout(TIMEOUT)
                            .await()

                    withTimeout(TIMEOUT.toMillis()) {
                        val refused = runCatching { request("refused") }.exceptionOrNull()
                        assertEquals(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            (refused as ZLinkFrameworkException).kind(),
                        )
                        assertEquals(setOf("old-message"), fixture.messages.references())

                        fixture.endReleaseWait()
                        assertTrue(request("next") > ended.objectGeneration())
                    }
                    fixture.awaitNoMessages()
                    assertEquals(listOf("next"), handled)
                }
        }
    }

    class Instance(override val context: ZLinkInstanceSpotContext) : ZLinkSuspendingInstanceSpot() {
        override fun configure() {
            context.handlers().addPacket<ProbeHandler>()
        }
    }

    class ProbeHandler : ZLinkSuspendingSpotRequestHandler<Instance, Probe, Long> {
        override suspend fun handle(spot: Instance, request: Probe): Long {
            handled.add(request.value)
            return spot.context.objectGeneration()
        }
    }

    data class Probe(val value: String)

    private companion object {
        const val SPOT_ID = "kotlin-unfinished"
        val TIMEOUT: Duration = Duration.ofSeconds(10)
        val handled = CopyOnWriteArrayList<String>()
    }
}
