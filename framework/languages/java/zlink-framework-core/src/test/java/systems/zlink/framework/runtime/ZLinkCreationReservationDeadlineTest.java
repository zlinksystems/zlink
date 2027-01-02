package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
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
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorMembershipLifecycle;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkCreationReservationDeadlineTest {
    // Allow cold node placement and lease checks to finish before the selected read or write.
    private static final Duration CALLER_TIMEOUT = Duration.ofSeconds(3);

    @ParameterizedTest
    @ValueSource(strings = {"actor", "spot"})
    void callerDeadlineDuringAuthorityReadPreventsReservation(String kind) throws Exception {
        var store = new ReservationStore(kind, Gate.READ);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            var call = submitGetOrCreate(runtime, kind, CALLER_TIMEOUT);
            assertEntered(store, call);
            assertDeadline(call);
            assertEquals(0, store.writeAttempts.get());
        } finally {
            store.release.complete(null);
        }
    }

    @ParameterizedTest
    @CsvSource({"actor,RESERVE", "spot,RESERVE", "actor,READY", "spot,READY"})
    void callerDeadlineWhileStoreWriteIsPending(String kind, Gate gate) throws Exception {
        var store = new ReservationStore(kind, gate);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            var call = submitGetOrCreate(runtime, kind, CALLER_TIMEOUT);
            assertEntered(store, call);
            assertDeadline(call);
            assertTrue(store.writeAttempts.get() >= (gate == Gate.RESERVE ? 1 : 2));
        } finally {
            store.release.complete(null);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"actor", "spot"})
    void unansweredReservationIsRetriedBeforeDeadline(String kind) {
        var store = new ReservationStore(kind, Gate.CANCEL_ONCE);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            submitGetOrCreate(runtime, kind, Duration.ofSeconds(30))
                    .toCompletableFuture()
                    .copy()
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            assertTrue(store.writeAttempts.get() >= 2, "the reservation must be retried");
        }
    }

    private static void assertEntered(ReservationStore store, CompletionStage<?> call)
            throws Exception {
        assertTrue(
                CompletableFuture.anyOf(store.entered, call.toCompletableFuture())
                        .handle((value, failure) -> store.entered.isDone())
                        .get(5, TimeUnit.SECONDS),
                "the call ended before the Store entered " + store.gate);
    }

    private static void assertDeadline(CompletionStage<?> call) {
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                call.toCompletableFuture()
                                        .copy()
                                        .orTimeout(5, TimeUnit.SECONDS)
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    private static DefaultZLinkFrameworkOptions options(ReservationStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh("deadline")
                .listen("tcp://127.0.0.1:0")
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation())
                .addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        return options;
    }

    private static CompletionStage<?> submitGetOrCreate(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime,
            String kind,
            Duration timeout) {
        return kind.equals("actor")
                ? runtime.actorManager()
                        .getOrCreate("deadline-object", "player")
                        .timeout(timeout)
                        .submit()
                : runtime.spotManager()
                        .getOrCreate("deadline-object", "room")
                        .timeout(timeout)
                        .submit();
    }

    private enum Gate {
        READ,
        RESERVE,
        READY,
        CANCEL_ONCE
    }

    private static final class ReservationStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationRepository();
        private final AtomicInteger writeAttempts = new AtomicInteger();
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private final String authorityKey;
        private final Gate gate;

        ReservationStore(String kind, Gate gate) {
            this.authorityKey = "authority\0" + kind + "\0deadline-object";
            this.gate = gate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (gate == Gate.READ && key.value().equals(authorityKey)) {
                entered.complete(null);
                return release.thenCompose(ignored -> inner.read(key, cancellation));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (request.mutations().stream()
                    .noneMatch(
                            mutation ->
                                    mutation instanceof ZLinkStorePut put
                                            && put.key().value().equals(authorityKey))) {
                return inner.write(request, cancellation);
            }
            int attempt = writeAttempts.incrementAndGet();
            if (gate == Gate.CANCEL_ONCE && attempt == 1) {
                return CompletableFuture.failedFuture(new CancellationException("Store cancelled"));
            }
            if ((gate == Gate.RESERVE && attempt == 1) || (gate == Gate.READY && attempt == 2)) {
                entered.complete(null);
                return failWhenCancelled(cancellation);
            }
            return inner.write(request, cancellation);
        }

        private CompletionStage<ZLinkStoreWriteResult> failWhenCancelled(
                ZLinkStoreCancellation cancellation) {
            if (release.isDone() || cancellation.isCancellationRequested()) {
                return CompletableFuture.failedFuture(new CancellationException("Store cancelled"));
            }
            return CompletableFuture.runAsync(
                            () -> {}, CompletableFuture.delayedExecutor(5, TimeUnit.MILLISECONDS))
                    .thenCompose(ignored -> failWhenCancelled(cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context)
            implements ZLinkEntrySpot<ZLinkActor>, Membership {}

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor>, Membership {}

    private interface Membership extends ZLinkSpotActorMembershipLifecycle<ZLinkActor> {
        @Override
        default CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        default CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
