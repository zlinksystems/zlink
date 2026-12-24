/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The Store recorded Ready, but the host got no answer. The host does not guess the result (§10),
 * and the next message to that object is processed.
 */
final class ZLinkUnansweredReadyTest {
    private static final List<String> HANDLED = new CopyOnWriteArrayList<>();
    private static final AtomicInteger CREATED = new AtomicInteger();
    // Runs in the application callback that comes right before the Ready write.
    private static volatile Runnable beforeReady;

    @BeforeEach
    void reset() {
        HANDLED.clear();
        CREATED.set(0);
        beforeReady = () -> {};
    }

    @Test
    void theNextMessageStartsTheInstanceSpotFromItsReadyRecord() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> store.loseNextReply = true;
            var first = askInstance(host, "first");
            assertThrows(CompletionException.class, () -> await(first));
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.spot("instance")));

            assertEquals(new Echo("second"), await(askInstance(host, "second")));
            // The message of the failed creation is not kept for the next one.
            assertEquals(List.of("second"), HANDLED);
            assertEquals(2, CREATED.get());
        }
    }

    @Test
    void theUserSpotIsUsedWhenTheStoreConfirmsItsReadyRecord() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> store.loseNextReply = true;
            await(host.spotManager().getOrCreate("room", "room").submit());

            assertEquals(new Echo("next"), await(askRoom(host, "next")));
            assertEquals(1, CREATED.get());
        }
    }

    @Test
    void theActorIsUsedWhenTheStoreConfirmsItsReadyRecord() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> store.loseNextReply = true;
            await(host.actorManager().getOrCreate("player", "player").submit());

            assertEquals(new Echo("next"), await(askPlayer(host, "next")));
            assertEquals(1, CREATED.get());
        }
    }

    @Test
    void theUserSpotIsCreatedAgainAfterAnOutageHidItsReadyRecord() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> stopBehindTheNextWrite(store);
            var first = host.spotManager().getOrCreate("room", "room").submit();
            assertThrows(CompletionException.class, () -> await(first));
            store.unavailable = false;
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.spot("room")));

            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host)));
            await(host.spotManager().getOrCreate("room", "room").submit());
            assertEquals(new Echo("next"), await(askRoom(host, "next")));
            assertEquals(2, CREATED.get());
        }
    }

    @Test
    void theActorIsCreatedAgainAfterAnOutageHidItsReadyRecord() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> stopBehindTheNextWrite(store);
            var first = host.actorManager().getOrCreate("player", "player").submit();
            assertThrows(CompletionException.class, () -> await(first));
            store.unavailable = false;
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.actor("player")));

            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host)));
            await(host.actorManager().getOrCreate("player", "player").submit());
            assertEquals(new Echo("next"), await(askPlayer(host, "next")));
            assertEquals(2, CREATED.get());
        }
    }

    private static void stopBehindTheNextWrite(ZLinkReplaceableStore store) {
        store.beforeNextWrite =
                () -> {
                    store.loseNextReply = true;
                    store.unavailable = true;
                };
    }

    private static CompletionStage<Echo> askInstance(ZLinkFrameworkRuntime host, String value) {
        return host.route()
                .requestToSpot("instance", new Echo(value))
                .instanceSpot("instance")
                .timeout(Duration.ofSeconds(20))
                .submit(Echo.class);
    }

    private static CompletionStage<Echo> askRoom(ZLinkFrameworkRuntime host, String value) {
        return host.route()
                .requestToSpot("room", new Echo(value))
                .timeout(Duration.ofSeconds(20))
                .submit(Echo.class);
    }

    private static CompletionStage<Echo> askPlayer(ZLinkFrameworkRuntime host, String value) {
        return host.actorClient()
                .requestToActor("player", new Echo(value))
                .timeout(Duration.ofSeconds(20))
                .submit(Echo.class);
    }

    private static boolean isReady(ZLinkReplaceableStore store, String key) {
        var read = await(new ZLinkProviderLocationRepository(store).read(key, () -> false));
        return assertInstanceOf(ZLinkAuthoritySnapshot.class, read).steadyReady();
    }

    private static ZLinkFrameworkRuntime start(ZLinkReplaceableStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        // Only the test renews, and no real delay on this machine closes the host.
        options.configureLocations().setOwnerLeaseTtl(Duration.ofHours(1));
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofMinutes(10));
        options.configureLocations().setOwnerLeaseRenewTimeout(Duration.ofSeconds(30));
        options.configureLocations().setOwnerIsolationTimeout(Duration.ofHours(2));
        options.configureLocations().setPollingInterval(Duration.ofHours(1));
        var objects =
                options.addRouteMesh("game")
                        .listen("inproc://unanswered-ready-" + UUID.randomUUID())
                        .setRoutingId(RoutingId.from("unanswered-ready"))
                        .objects()
                        .server();
        objects.addInstanceSpotFactory(
                "instance", Instance.class, factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        objects.addEntrySpot(Entry.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation());
        var host =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .locationStores(
                                        ZLinkRegisteredLocationStores.fromUnified(
                                                new ZLinkProviderLocationRepository(store))));
        return ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(host);
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().copy().orTimeout(30, TimeUnit.SECONDS).join();
    }

    private static CompletionStage<Void> created() {
        CREATED.incrementAndGet();
        var action = beforeReady;
        beforeReady = () -> {};
        action.run();
        return CompletableFuture.completedFuture(null);
    }

    private static CompletionStage<Echo> handled(Echo request) {
        HANDLED.add(request.value());
        return CompletableFuture.completedFuture(request);
    }

    public record Echo(String value) {}

    public record Instance(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public void configure() {
            context.handlers().addPacket(InstanceHandler.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return created();
        }
    }

    public static final class InstanceHandler
            implements ZLinkSpotRequestHandler<Instance, Echo, Echo> {
        @Override
        public CompletionStage<Echo> handle(Instance spot, Echo request) {
            return handled(request);
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(RoomHandler.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return created();
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomHandler implements ZLinkSpotRequestHandler<Room, Echo, Echo> {
        @Override
        public CompletionStage<Echo> handle(Room spot, Echo request) {
            return handled(request);
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return created().thenApply(ignored -> new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(PlayerHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<Echo> echo(
                Entry spot, Player actor, ZLinkMessageContext context, Echo request) {
            return handled(request);
        }
    }
}
