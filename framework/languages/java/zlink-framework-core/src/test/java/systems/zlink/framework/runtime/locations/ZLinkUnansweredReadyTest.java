/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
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
import java.util.concurrent.ExecutionException;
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
    void theInstanceSpotIsUsedWhenTheStoreConfirmsItsReadyRecord() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> store.loseNextReply = true;
            assertEquals(new Echo("first"), await(askInstance(host, "first")));

            assertEquals(new Echo("second"), await(askInstance(host, "second")));
            assertEquals(List.of("first", "second"), HANDLED);
            assertEquals(1, CREATED.get());
        }
    }

    /** The request expires independently of Ready confirmation, including across lease renewal. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theInstanceSpotKeepsItsGenerationAfterTheFirstRequestExpires(boolean renewed) {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> stopBehindTheNextWrite(store);
            var first =
                    host.route()
                            .requestToSpot("instance", new Echo("first"))
                            .instanceSpot("instance")
                            .timeout(Duration.ofSeconds(2))
                            .submit(Echo.class);
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureOf(first));
            store.unavailable = false;
            var key = ZLinkAuthorityKeyCodec.spot("instance");
            var ready = snapshot(store, key);
            assertTrue(ready.steadyReady());

            if (renewed) renew(host);
            assertEquals(new Echo("second"), await(askInstance(host, "second")));
            renew(host);
            assertEquals(new Echo("third"), await(askInstance(host, "third")));
            assertTrue(ready.sameIncarnation(snapshot(store, key)));
            assertEquals(List.of("first", "second", "third"), HANDLED);
            assertEquals(1, CREATED.get());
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

    /**
     * Per §7, while the target's owner lease is alive, an unanswered Ready read failure is retried
     * instead of abandoning confirmation. The source ends at its deadline while the Store is down;
     * once the Store returns, the target confirms its Ready and keeps the object across renewal.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theUserSpotOpensOnceTheStoreAnswersAgain(boolean renewed) {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> stopBehindTheNextWrite(store);
            var first =
                    host.spotManager()
                            .getOrCreate("room", "room")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureOf(first));
            store.unavailable = false;
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.spot("room")));

            if (renewed) renew(host);
            await(host.spotManager().getOrCreate("room", "room").submit());
            assertEquals(new Echo("next"), await(askRoom(host, "next")));
            renew(host);
            assertEquals(new Echo("later"), await(askRoom(host, "later")));
            assertEquals(1, CREATED.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theActorOpensOnceTheStoreAnswersAgain(boolean renewed) {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> stopBehindTheNextWrite(store);
            var first =
                    host.actorManager()
                            .getOrCreate("player", "player")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureOf(first));
            store.unavailable = false;
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.actor("player")));

            if (renewed) renew(host);
            await(host.actorManager().getOrCreate("player", "player").submit());
            assertEquals(new Echo("next"), awaitConfirmed(host, "next"));
            renew(host);
            assertEquals(new Echo("later"), await(askPlayer(host, "later")));
            assertEquals(1, CREATED.get());
        }
    }

    @Test
    void theHostFindsWhatItsStoreHoldsOnceItAnswersAgain() {
        var store = new ZLinkReplaceableStore();
        try (var host = start(store)) {
            beforeReady = () -> stopBehindTheNextWrite(store);
            var room =
                    host.spotManager()
                            .getOrCreate("room", "room")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureOf(room));
            // While the Store is silent the host cannot tell, so it names no object either.
            var found = host.spotManager().find("room");
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failureOf(found));
            store.unavailable = false;
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.spot("room")));
            assertTrue(await(host.spotManager().find("room")).isPresent());

            beforeReady = () -> stopBehindTheNextWrite(store);
            var player =
                    host.actorManager()
                            .getOrCreate("player", "player")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureOf(player));
            store.unavailable = false;
            assertTrue(isReady(store, ZLinkAuthorityKeyCodec.actor("player")));
            assertTrue(await(host.actorManager().find("player")).isPresent());
        }
    }

    private static void renew(ZLinkFrameworkRuntime host) {
        assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host)));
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

    private static Echo awaitConfirmed(ZLinkFrameworkRuntime host, String value) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            try {
                return await(askPlayer(host, value));
            } catch (CompletionException failure) {
                Throwable cause = failure.getCause();
                while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                        && cause.getCause() != null) cause = cause.getCause();
                if (cause instanceof ZLinkFrameworkException framework
                        && framework.kind() == ZLinkFrameworkErrorKind.NOT_FOUND
                        && System.nanoTime() < deadline) {
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw failure;
                    }
                    continue;
                }
                throw failure;
            }
        }
    }

    private static boolean isReady(ZLinkReplaceableStore store, String key) {
        return snapshot(store, key).steadyReady();
    }

    private static ZLinkAuthoritySnapshot snapshot(ZLinkReplaceableStore store, String key) {
        var read = await(new ZLinkProviderLocationRepository(store).read(key, () -> false));
        return assertInstanceOf(ZLinkAuthoritySnapshot.class, read);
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

    /** The kind of the failure that ended the call. A call that has not ended fails the test. */
    private static ZLinkFrameworkErrorKind failureOf(CompletionStage<?> stage) {
        Throwable failure = assertThrows(CompletionException.class, () -> await(stage));
        while ((failure instanceof CompletionException || failure instanceof ExecutionException)
                && failure.getCause() != null) failure = failure.getCause();
        return assertInstanceOf(ZLinkFrameworkException.class, failure).kind();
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
