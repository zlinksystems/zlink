package systems.zlink.samples.zoneworld.server.zone.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.samples.zoneworld.server.configuration.NodeCensus;
import systems.zlink.samples.zoneworld.server.configuration.NodeMaintenanceState;
import systems.zlink.samples.zoneworld.server.configuration.SampleTopology;
import systems.zlink.samples.zoneworld.server.zone.actors.PlayerActor;
import systems.zlink.samples.zoneworld.shared.Messages;

import java.lang.reflect.Proxy;
import java.util.Map;

final class ZoneSpotResidentIdentityTest {
    @Test
    void lateOldIncarnationCallbacksCannotRemoveCurrentResident() throws Exception {
        ZoneSpot spot =
                new ZoneSpot(
                        proxy(ZLinkSpotContext.class, "spotId", "zone-nw"),
                        new NodeMaintenanceState(),
                        new NodeCensus(),
                        proxy(ZLinkActorClient.class, null, null),
                        new SampleTopology(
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
                                null,
                                null));
        PlayerActor old = new PlayerActor("player-1", proxy(ZLinkActorContext.class, null, null));
        PlayerActor current =
                new PlayerActor("player-1", proxy(ZLinkActorContext.class, null, null));
        Map<String, PlayerActor> residents = spot.residents;

        residents.put(current.actorId(), current);
        spot.onLeaveActor(old).toCompletableFuture().join();
        assertSame(current, residents.get(current.actorId()));
        spot.onLeaveActor(current).toCompletableFuture().join();
        assertFalse(residents.containsKey(current.actorId()));

        residents.put(current.actorId(), current);
        spot.onDisconnectActor(old).toCompletableFuture().join();
        assertSame(current, residents.get(current.actorId()));
        spot.onDisconnectActor(current).toCompletableFuture().join();
        assertFalse(residents.containsKey(current.actorId()));
    }

    @Test
    void outOfOrderPositionUpdateCannotRollbackAuthoritativeActorPosition() {
        ZoneSpot spot =
                new ZoneSpot(
                        proxy(ZLinkSpotContext.class, "spotId", "zone-ne"),
                        new NodeMaintenanceState(),
                        new NodeCensus(),
                        proxy(ZLinkActorClient.class, null, null),
                        new SampleTopology(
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
                                null,
                                null));
        PlayerActor actor =
                new PlayerActor("player-1", proxy(ZLinkActorContext.class, "objectGeneration", 1L));
        Messages.EnterZoneReq join =
                new Messages.EnterZoneReq("player-1", 55, 25, true, false, "zone-nw", false);
        ZLinkMessage joinMessage = ZLinkMessage.of(join);

        spot.onActorJoin(actor.actorId(), joinMessage).toCompletableFuture().join();
        spot.onJoinedActor(actor).toCompletableFuture().join();
        actor.updatePosition(75, 25);

        // Stale out-of-order position update must update only the projection, never PlayerActor.
        spot.applyPosition(new Messages.UpdatePositionMsg("player-1", 65, 25, true));
        assertEquals(75, actor.x());
        assertEquals(25, actor.y());
        assertEquals(65, spot.statePlayers().getFirst().x());
        assertEquals(25, spot.statePlayers().getFirst().y());

        spot.onLeaveActor(actor).toCompletableFuture().join();
        assertFalse(
                spot.statePlayers().stream()
                        .anyMatch(player -> player.playerId().equals("player-1")));
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, String methodName, Object value) {
        return (T)
                Proxy.newProxyInstance(
                        type.getClassLoader(),
                        new Class<?>[] {type},
                        (proxy, method, arguments) ->
                                method.getName().equals(methodName)
                                        ? value
                                        : throwUnsupported(method.getName()));
    }

    private static Object throwUnsupported(String methodName) {
        throw new UnsupportedOperationException(methodName);
    }
}
