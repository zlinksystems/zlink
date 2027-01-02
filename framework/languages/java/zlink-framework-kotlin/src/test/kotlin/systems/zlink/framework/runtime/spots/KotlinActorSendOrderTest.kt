package systems.zlink.framework.runtime.spots

import java.util.concurrent.CompletableFuture
import kotlinx.coroutines.future.await
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import systems.zlink.framework.kotlin.kotlin
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository
import systems.zlink.framework.runtime.spots.ZLinkLocalAdmissionOrderTest.ACTOR
import systems.zlink.framework.runtime.spots.ZLinkLocalAdmissionOrderTest.HeldLookup
import systems.zlink.framework.runtime.spots.ZLinkLocalAdmissionOrderTest.OTHER_ACTOR
import systems.zlink.framework.runtime.spots.ZLinkLocalAdmissionOrderTest.Probe
import systems.zlink.framework.runtime.spots.ZLinkLocalAdmissionOrderTest.handled
import systems.zlink.framework.runtime.spots.ZLinkLocalAdmissionOrderTest.receivedByActor

class KotlinActorSendOrderTest {
    /** The Java test of the same name states why the message to the other Actor is sent. */
    @Test
    fun messageWhoseLookupWaitsStaysAheadOfTheNextMessage() = runBlocking {
        ZLinkLocalAdmissionOrderTest.reset()
        ZLinkLocalAdmissionOrderTest.startOwner(ZLinkInMemoryLocationRepository()).use { owner ->
            val client = owner.actorClient().kotlin()
            val lookup = HeldLookup(owner)
            try {
                withTimeout(10_000) {
                    val first = launch { client.sendToActor(ACTOR, Probe(0)).await() }
                    CompletableFuture.anyOf(lookup.held, handled(0)).await()
                    val second = launch { client.sendToActor(ACTOR, Probe(1)).await() }
                    val other = launch { client.sendToActor(OTHER_ACTOR, Probe(2)).await() }
                    handled(2).await()
                    lookup.release.complete(null)
                    joinAll(first, second, other)
                    handled(0).await()
                    handled(1).await()
                }
            } finally {
                lookup.release.complete(null)
            }
            assertEquals(listOf(0, 1), receivedByActor())
        }
    }
}
