package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.locations.ZLinkEndedOwnerFixture.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMeshNodeBuilder;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.spots.*;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An Actor or a User Spot whose owner ended is created again under every relocation policy
 * (location runtime §6.1). The requests come from a node that registers no object type.
 */
final class ZLinkEndedOwnerRecreationTest {
    private static final RoutingId ENDED_RID = RoutingId.from("ended-host");
    private static final RoutingId CLIENT_RID = RoutingId.from("session-host");
    private static final String ID = "ended-object";
    private static final AtomicInteger factories = new AtomicInteger();

    enum Creation {
        ACTOR_CREATE,
        ACTOR_GET_OR_CREATE,
        SPOT_WIDE_GET_OR_CREATE,
        PER_ACTOR_GET_OR_CREATE;

        boolean actor() {
            return this == ACTOR_CREATE || this == ACTOR_GET_OR_CREATE;
        }

        String key() {
            return actor() ? ZLinkAuthorityKeyCodec.actor(ID) : ZLinkAuthorityKeyCodec.spot(ID);
        }

        CompletionStage<?> submit(ZLinkFrameworkRuntime host) {
            return switch (this) {
                case ACTOR_CREATE ->
                        host.actorManager().create(ID, ACTOR_TYPE).inMesh(MESH).submit();
                case ACTOR_GET_OR_CREATE ->
                        host.actorManager().getOrCreate(ID, ACTOR_TYPE).inMesh(MESH).submit();
                default -> host.spotManager().getOrCreate(ID, TYPE).inMesh(MESH).submit();
            };
        }
    }

    private final ZLinkEndedOwnerFixture fixture = new ZLinkEndedOwnerFixture();

    @BeforeEach
    void reset() {
        factories.set(0);
    }

    private ZLinkAuthoritySnapshot ended(Creation creation) {
        return fixture.ended(
                creation.actor()
                        ? ZLinkPlacementObjectKind.ACTOR
                        : ZLinkPlacementObjectKind.USER_SPOT,
                ID,
                ENDED_RID,
                Optional.empty());
    }

    private void assertUnchanged(Creation creation, ZLinkAuthoritySnapshot before) {
        assertEquals(before.storeVersion(), fixture.authority(creation.key()).storeVersion());
        assertEquals(1, fixture.activeSlots(ENDED_RID, creation.actor()));
        assertEquals(0, factories.get());
    }

    private static void server(
            ZLinkMeshNodeBuilder mesh,
            ZLinkUserSpotExecutionMode mode,
            ZLinkObjectMaintenancePolicyKind policy) {
        mesh.objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        ACTOR_TYPE,
                        Player.class,
                        PlayerFactory.class,
                        factory -> {
                            switch (policy) {
                                case RECREATE -> factory.recreateOnRelocation();
                                case SNAPSHOT -> factory.preserveStateWith(PlayerAdapter.class);
                                default -> factory.disableRelocation();
                            }
                        })
                .addSpotFactory(
                        TYPE,
                        Room.class,
                        factory -> {
                            factory.executionMode(mode);
                            switch (policy) {
                                case RECREATE -> factory.recreateOnRelocation();
                                case SNAPSHOT -> factory.preserveStateWith(RoomAdapter.class);
                                default -> factory.disableRelocation();
                            }
                        });
    }

    @ParameterizedTest
    @CsvSource({
        "ACTOR_CREATE, DISABLED",
        "ACTOR_CREATE, RECREATE",
        "ACTOR_CREATE, SNAPSHOT",
        "ACTOR_GET_OR_CREATE, DISABLED",
        "ACTOR_GET_OR_CREATE, RECREATE",
        "ACTOR_GET_OR_CREATE, SNAPSHOT",
        "SPOT_WIDE_GET_OR_CREATE, DISABLED",
        "SPOT_WIDE_GET_OR_CREATE, RECREATE",
        "SPOT_WIDE_GET_OR_CREATE, SNAPSHOT",
        // A PerActor User Spot accepts no other policy.
        "PER_ACTOR_GET_OR_CREATE, RECREATE"
    })
    void anEndedObjectIsCreatedAgainUnderEveryPolicy(
            Creation creation, ZLinkObjectMaintenancePolicyKind policy) throws Exception {
        var ended = ended(creation);
        var mode =
                creation == Creation.PER_ACTOR_GET_OR_CREATE
                        ? ZLinkUserSpotExecutionMode.PER_ACTOR
                        : ZLinkUserSpotExecutionMode.SPOT_WIDE;
        try (var target =
                        fixture.start(
                                ZLinkEndedInstanceIntentTest.TARGET_RID,
                                mesh -> server(mesh, mode, policy));
                var client = fixture.start(CLIENT_RID, mesh -> mesh.objects().client())) {
            ZLinkEndedInstanceIntentTest.awaitTargetPeer(client);
            assertUnavailable(creation.submit(client));
            assertUnchanged(creation, ended);

            fixture.endReleaseWait();
            await(creation.submit(client));
            var current = fixture.authority(creation.key());
            assertTrue(current.objectGeneration() > ended.objectGeneration());
            assertEquals(
                    ZLinkEndedInstanceIntentTest.TARGET_RID,
                    current.allocation().descriptor().rid());
            assertEquals(0, fixture.activeSlots(ENDED_RID, creation.actor()));
            assertEquals(1, factories.get());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Creation.class,
            names = {"ACTOR_CREATE", "ACTOR_GET_OR_CREATE", "SPOT_WIDE_GET_OR_CREATE"})
    void anEndedObjectIsReleasedWithoutATarget(Creation creation) throws Exception {
        var ended = ended(creation);
        try (var client = fixture.start(CLIENT_RID, mesh -> mesh.objects().client())) {
            assertUnavailable(creation.submit(client));
            assertUnchanged(creation, ended);

            fixture.endReleaseWait();
            assertUnavailable(creation.submit(client));
            assertInstanceOf(ZLinkAuthorityMissing.class, fixture.read(creation.key()));
            assertEquals(0, fixture.activeSlots(ENDED_RID, creation.actor()));
            assertEquals(0, factories.get());
        }
    }

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            factories.incrementAndGet();
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class PlayerAdapter implements ZLinkActorRelocationAdapter<Player> {
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomAdapter implements ZLinkSpotRelocationAdapter<Room> {
        public CompletionStage<byte[]> capture(
                Room spot, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        public CompletionStage<Void> restore(
                Room spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
            factories.incrementAndGet();
        }

        public ZLinkSpotContext context() {
            return context;
        }

        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
