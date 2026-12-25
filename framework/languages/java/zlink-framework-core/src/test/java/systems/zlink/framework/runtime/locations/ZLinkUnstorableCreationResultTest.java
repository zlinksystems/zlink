/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationTerminal;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** A creation callback whose result cannot be stored ends as a failed creation (§7). */
final class ZLinkUnstorableCreationResultTest {
    private static final String MESH = "unstorable-result";
    private static final RoutingId RID = RoutingId.from("unstorable-result-node");
    private static final AtomicInteger CALLBACKS = new AtomicInteger();
    private static volatile Result result;

    enum Result {
        LARGE_ACCEPT(true),
        LARGE_REJECT(false),
        UNREADABLE_ACCEPT(true),
        UNREADABLE_REJECT(false);

        private final boolean accepted;

        Result(boolean accepted) {
            this.accepted = accepted;
        }

        Object reply() {
            return this == LARGE_ACCEPT || this == LARGE_REJECT
                    ? "x".repeat(ZLinkCreationOperationTerminal.MAX_REPLY_ENVELOPE_SIZE)
                    : new Unreadable();
        }
    }

    @BeforeEach
    void reset() {
        CALLBACKS.set(0);
    }

    @ParameterizedTest
    @EnumSource(Result.class)
    void anActorResultThatCannotBeStoredIsAFailedCreation(Result unstorable) throws Exception {
        var store = new RecordingStore();
        try (var runtime = start(store)) {
            result = unstorable;
            assertFailedOnce(
                    store,
                    ZLinkAuthorityKeyCodec.actor("player-1"),
                    runtime.actorManager().create("player-1", "player").submit());
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.actors(runtime)
                            .localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .isEmpty());

            result = null;
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    runtime.actorManager()
                            .getOrCreate("player-1", "player")
                            .submit()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS));
            assertEquals(2, CALLBACKS.get());
        }
    }

    @ParameterizedTest
    @EnumSource(Result.class)
    void aUserSpotResultThatCannotBeStoredIsAFailedCreation(Result unstorable) throws Exception {
        var store = new RecordingStore();
        try (var runtime = start(store)) {
            result = unstorable;
            assertFailedOnce(
                    store,
                    ZLinkAuthorityKeyCodec.spot("room-1"),
                    runtime.spotManager().getOrCreate("room-1", "room").inMesh(MESH).submit());
            // A rejected Spot was already discarded, without onClosing, when its callback answered.
            assertEquals(unstorable.accepted ? 1 : 0, Room.CLOSED.get());

            result = null;
            runtime.spotManager()
                    .getOrCreate("room-1", "room")
                    .inMesh(MESH)
                    .submit()
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            assertEquals(2, CALLBACKS.get());
        }
    }

    /** One callback, one stored failure, and neither the reservation nor the object stays. */
    private static void assertFailedOnce(
            RecordingStore store, String key, CompletionStage<?> creation) throws Exception {
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> creation.toCompletableFuture().get(10, TimeUnit.SECONDS));
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(1, CALLBACKS.get());
        assertEquals(1, store.terminals.size());
        var stored =
                new ZLinkServiceM6BWireCodec()
                        .decodeCreationOperationTerminal(store.terminals.getFirst(), MESH, RID);
        assertNull(stored.creation());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                new ZLinkProviderLocationRepository(store)
                        .read(key, () -> false)
                        .toCompletableFuture()
                        .get(10, TimeUnit.SECONDS));
    }

    private static ZLinkFrameworkRuntime start(RecordingStore store) throws Exception {
        Room.CLOSED.set(0);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("inproc://unstorable-result-" + System.nanoTime())
                .setRoutingId(RID)
                // A slot that stayed pending would refuse the next creation.
                .setActorCapacity(1)
                .setSpotCapacity(1);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        return ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                ZLinkFrameworkRuntimeTestAccess.start(options));
    }

    private static final class RecordingStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationStore inner = new ZLinkInMemoryLocationStore();
        private final List<byte[]> terminals = new CopyOnWriteArrayList<>();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            for (var mutation : request.mutations()) {
                if (mutation instanceof ZLinkStorePut put
                        && put.key().value().contains("creation-terminal")) {
                    terminals.add(put.bytes());
                }
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    public static final class Unreadable {
        public String getValue() {
            throw new IllegalStateException("unreadable");
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage request) {
            CALLBACKS.incrementAndGet();
            var current = result;
            return CompletableFuture.completedFuture(
                    current == null
                            ? ZLinkActorCreateResponse.accept()
                            : current.accepted
                                    ? ZLinkActorCreateResponse.accept(current.reply())
                                    : ZLinkActorCreateResponse.reject(current.reply()));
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

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor> {
        private static final AtomicInteger CLOSED = new AtomicInteger();

        @Override
        public CompletionStage<Void> onClosing() {
            CLOSED.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            CALLBACKS.incrementAndGet();
            var current = result;
            return CompletableFuture.completedFuture(
                    current == null
                            ? ZLinkSpotCreateResponse.accept()
                            : current.accepted
                                    ? ZLinkSpotCreateResponse.accept(current.reply())
                                    : ZLinkSpotCreateResponse.reject(current.reply()));
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
