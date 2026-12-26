package systems.zlink.samples.kotlin.zoneworld.server.zone

import java.lang.reflect.Proxy
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import systems.zlink.framework.actors.ZLinkActorClient
import systems.zlink.framework.actors.ZLinkActorContext
import systems.zlink.framework.messaging.ZLinkMessage
import systems.zlink.framework.spots.ZLinkSpotContext
import systems.zlink.samples.kotlin.zoneworld.server.configuration.NodeCensus
import systems.zlink.samples.kotlin.zoneworld.server.configuration.NodeMaintenanceState
import systems.zlink.samples.kotlin.zoneworld.server.configuration.SampleTopology
import systems.zlink.samples.kotlin.zoneworld.shared.Messages

class ZoneSpotResidentIdentityTest {
    @Test
    fun lateOldIncarnationCallbacksCannotRemoveCurrentResident() {
        val spot =
            ZoneSpot(
                proxy(ZLinkSpotContext::class.java, "spotId", "zone-nw"),
                NodeMaintenanceState(),
                NodeCensus(),
                proxy(ZLinkActorClient::class.java, null, null),
                SampleTopology(
                    "zone",
                    "zone-node-1",
                    "tcp://127.0.0.1:1",
                    null,
                    "http://127.0.0.1:1",
                    "test",
                    "redis://127.0.0.1:1",
                    "test:",
                    false,
                    false,
                    false,
                    "",
                    1,
                ),
            )
        val old = PlayerActor("player-1", proxy(ZLinkActorContext::class.java, null, null))
        val current = PlayerActor("player-1", proxy(ZLinkActorContext::class.java, null, null))
        val residents = spot.residents

        residents[current.actorId] = current
        spot.onLeaveActor(old).toCompletableFuture().join()
        assertSame(current, residents[current.actorId])
        spot.onLeaveActor(current).toCompletableFuture().join()
        assertFalse(residents.containsKey(current.actorId))

        residents[current.actorId] = current
        spot.onDisconnectActor(old).toCompletableFuture().join()
        assertSame(current, residents[current.actorId])
        spot.onDisconnectActor(current).toCompletableFuture().join()
        assertFalse(residents.containsKey(current.actorId))
    }

    @Test
    fun outOfOrderPositionUpdateCannotRollbackAuthoritativeActorPosition() {
        val spot =
            ZoneSpot(
                proxy(ZLinkSpotContext::class.java, "spotId", "zone-ne"),
                NodeMaintenanceState(),
                NodeCensus(),
                proxy(ZLinkActorClient::class.java, null, null),
                SampleTopology(
                    "zone",
                    "zone-node-2",
                    "tcp://127.0.0.1:1",
                    null,
                    "http://127.0.0.1:1",
                    "test",
                    "redis://127.0.0.1:1",
                    "test:",
                    false,
                    false,
                    false,
                    "",
                    1,
                ),
            )
        val actor =
            PlayerActor("player-1", proxy(ZLinkActorContext::class.java, "objectGeneration", 1L))
        val join = Messages.EnterZoneReq("player-1", 55, 25, true, false, "zone-nw", false)
        val joinMessage = ZLinkMessage.of(join)

        spot.onActorJoin(actor.actorId, joinMessage).toCompletableFuture().join()
        spot.onJoinedActor(actor).toCompletableFuture().join()
        actor.updatePosition(75, 25)

        // Stale out-of-order position update must update only the projection, never PlayerActor.
        spot.applyPosition(Messages.UpdatePositionMsg("player-1", 65, 25, true))
        assertEquals(75, actor.x)
        assertEquals(25, actor.y)
        assertEquals(65, spot.statePlayers().first().x)
        assertEquals(25, spot.statePlayers().first().y)

        spot.onLeaveActor(actor).toCompletableFuture().join()
        assertFalse(spot.statePlayers().any { it.playerId == "player-1" })
    }

    @Suppress("UNCHECKED_CAST")
    private fun <T> proxy(type: Class<T>, methodName: String?, value: Any?): T =
        Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { _, method, _ ->
            if (method.name == methodName) value
            else throw UnsupportedOperationException(method.name)
        } as T
}
