package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A handler asks its own Spot to close and ends without waiting for the result. The close and a
 * relocation follow the order in which they entered the Spot queue (spec 06-spot-address-messaging
 * §7, 05-host-relocation-flow §12).
 */
final class ZLinkSpotCloseRelocationOrderTest {
    private static final String MESH = "close-relocation-order";
    private static final Duration WAIT = Duration.ofSeconds(5);

    private static final AtomicReference<
                    CompletableFuture<ZLinkSerialExecutionQueue.RelocationBoundary>>
            BOUNDARY = new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<CompletableFuture<Boolean>>>
            CLOSE_STAGE = new AtomicReference<>();
    private static final AtomicReference<ZLinkSerialExecutionQueue> INSTANCE_QUEUE =
            new AtomicReference<>();
    private static final AtomicBoolean ON_CLOSING_CALLED = new AtomicBoolean();
    private static final AtomicReference<CompletableFuture<Void>> ON_CLOSING_ENTERED =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> ON_CLOSING_RELEASE =
            new AtomicReference<>();

    @Test
    void userSpotCloseBehindARelocationEndsUnavailable() throws Exception {
        var spotQueue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var infraQueue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue,
                        infraQueue,
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        false);
        var boundaryRef = new CompletableFuture<ZLinkSerialExecutionQueue.RelocationBoundary>();
        var closeRef = new CompletableFuture<CompletionStage<Void>>();
        var closeExecuted = new AtomicBoolean();

        try {
            var handler =
                    spotQueue.enqueueMessage(
                            new Object(),
                            ignored -> false,
                            () -> {
                                var boundary =
                                        spotQueue.reserveRelocationTurnBoundary().orElseThrow();
                                boundaryRef.complete(boundary);
                                closeRef.complete(
                                        serials.enqueueClose(
                                                () -> {
                                                    closeExecuted.set(true);
                                                    return CompletableFuture.completedFuture(null);
                                                },
                                                () -> false));
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {},
                            null);

            var boundary = boundaryRef.get(2, TimeUnit.SECONDS);
            var reached = boundary.reached().toCompletableFuture();
            reached.get(2, TimeUnit.SECONDS);
            handler.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertFalse(closeExecuted.get(), "Close must stay behind the relocation boundary");

            var seal =
                    spotQueue
                            .trySealRelocation(boundary)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS)
                            .orElseThrow();
            boundary.release();

            var close = closeRef.get(2, TimeUnit.SECONDS).toCompletableFuture();
            Throwable failure = null;
            try {
                close.get(2, TimeUnit.SECONDS);
            } catch (Exception ex) {
                failure = unwrap(ex);
            }
            var frameworkFailure = assertInstanceOf(ZLinkFrameworkException.class, failure);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkFailure.kind());
            assertFalse(closeExecuted.get());
            assertTrue(
                    spotQueue.abortRelocation(seal).toCompletableFuture().get(2, TimeUnit.SECONDS));
        } finally {
            spotQueue.close();
            infraQueue.close();
        }
    }

    @Test
    void userSpotCloseAheadOfARelocationRunsBeforeTheRelocationBoundary() throws Exception {
        var spotQueue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var infraQueue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue,
                        infraQueue,
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        false);
        var boundaryRef = new CompletableFuture<ZLinkSerialExecutionQueue.RelocationBoundary>();
        var closeRef = new CompletableFuture<CompletionStage<Void>>();
        var closeStarted = new CompletableFuture<Void>();
        var closeRelease = new CompletableFuture<Void>();
        var committed = new AtomicBoolean();

        try {
            var handler =
                    spotQueue.enqueueMessage(
                            new Object(),
                            ignored -> false,
                            () -> {
                                closeRef.complete(
                                        serials.enqueueClose(
                                                () -> {
                                                    closeStarted.complete(null);
                                                    return closeRelease.thenRun(
                                                            () -> committed.set(true));
                                                },
                                                committed::get));
                                var boundary =
                                        spotQueue.reserveRelocationTurnBoundary().orElseThrow();
                                boundaryRef.complete(boundary);
                                return CompletableFuture.completedFuture(null);
                            },
                            () -> {},
                            null);

            var boundary = boundaryRef.get(2, TimeUnit.SECONDS);
            handler.toCompletableFuture().get(2, TimeUnit.SECONDS);
            closeStarted.get(2, TimeUnit.SECONDS);
            assertFalse(
                    boundary.reached().toCompletableFuture().isDone(),
                    "Relocation boundary must stay behind a close queued ahead of it");

            closeRelease.complete(null);
            closeRef.get(2, TimeUnit.SECONDS).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(committed.get());
            boundary.reached().toCompletableFuture().get(2, TimeUnit.SECONDS);
            boundary.release();
            boundary.finished().toCompletableFuture().get(2, TimeUnit.SECONDS);
        } finally {
            closeRelease.complete(null);
            if (boundaryRef.isDone() && !boundaryRef.isCompletedExceptionally()) {
                boundaryRef.join().release();
            }
            spotQueue.close();
            infraQueue.close();
        }
    }

    @Test
    void instanceSpotCloseBehindARelocationEndsUnavailable() throws Exception {
        BOUNDARY.set(new CompletableFuture<>());
        CLOSE_STAGE.set(new CompletableFuture<>());
        INSTANCE_QUEUE.set(null);
        ON_CLOSING_CALLED.set(false);
        ON_CLOSING_ENTERED.set(new CompletableFuture<>());
        ON_CLOSING_RELEASE.set(CompletableFuture.completedFuture(null));

        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        options.addRouteMesh(MESH)
                .listen("inproc://" + MESH)
                .setRoutingId(RoutingId.from("close-node"))
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "order", ClosingOrderSpot.class, factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            awaitReady(runtime);
            runtime.route()
                    .requestToSpot("order-1", new TriggerCloseAfterBoundary())
                    .instanceSpot("order")
                    .inMesh(MESH)
                    .timeout(WAIT)
                    .submit(String.class)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var boundary = BOUNDARY.get().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            var reached = boundary.reached().toCompletableFuture();
            reached.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var queue = INSTANCE_QUEUE.get();
            var seal =
                    queue.trySealRelocation(boundary)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS)
                            .orElseThrow();
            boundary.release();

            var close = CLOSE_STAGE.get().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            Throwable failure = null;
            try {
                close.get(WAIT.toSeconds(), TimeUnit.SECONDS);
            } catch (Exception ex) {
                failure = unwrap(ex);
            }
            var frameworkFailure = assertInstanceOf(ZLinkFrameworkException.class, failure);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkFailure.kind());
            assertFalse(ON_CLOSING_CALLED.get());
            assertTrue(
                    queue.abortRelocation(seal)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS));
        }
    }

    @Test
    void instanceSpotCloseAheadOfARelocationRunsBeforeTheRelocationBoundary() throws Exception {
        BOUNDARY.set(new CompletableFuture<>());
        CLOSE_STAGE.set(new CompletableFuture<>());
        INSTANCE_QUEUE.set(null);
        ON_CLOSING_CALLED.set(false);
        var closingEntered = new CompletableFuture<Void>();
        var closingRelease = new CompletableFuture<Void>();
        ON_CLOSING_ENTERED.set(closingEntered);
        ON_CLOSING_RELEASE.set(closingRelease);

        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        options.addRouteMesh(MESH)
                .listen("inproc://" + MESH + "-close-first")
                .setRoutingId(RoutingId.from("close-first-node"))
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "order", ClosingOrderSpot.class, factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            awaitReady(runtime);
            runtime.route()
                    .requestToSpot("order-2", new TriggerCloseBeforeBoundary())
                    .instanceSpot("order")
                    .inMesh(MESH)
                    .timeout(WAIT)
                    .submit(String.class)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var boundary = BOUNDARY.get().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            closingEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertFalse(
                    boundary.reached().toCompletableFuture().isDone(),
                    "Relocation boundary must stay behind a close queued ahead of it");

            closingRelease.complete(null);
            var close = CLOSE_STAGE.get().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertTrue(close.get(WAIT.toSeconds(), TimeUnit.SECONDS));
            assertTrue(ON_CLOSING_CALLED.get());
            boundary.release();
        } finally {
            closingRelease.complete(null);
            var reserved = BOUNDARY.get();
            if (reserved != null && reserved.isDone() && !reserved.isCompletedExceptionally()) {
                reserved.join().release();
            }
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException
                || current instanceof java.util.concurrent.ExecutionException) {
            if (current.getCause() == null) break;
            current = current.getCause();
        }
        return current;
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                .toCompletableFuture()
                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
        if (!runtime.isReady()) {
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS));
        }
        assertTrue(runtime.isReady());
    }

    public record TriggerCloseAfterBoundary() {}

    public record CloseAfterBoundaryPacket() {}

    public record TriggerCloseBeforeBoundary() {}

    public record CloseBeforeBoundaryPacket() {}

    public record ClosingOrderSpot(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public void configure() {
            context.handlers().addPacket(TriggerHandler.class);
            context.handlers().addPacket(CloseAfterBoundaryHandler.class);
            context.handlers().addPacket(TriggerCloseBeforeHandler.class);
            context.handlers().addPacket(CloseBeforeBoundaryHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(
                systems.zlink.framework.spots.ZLinkSpotClosingContext closing) {
            ON_CLOSING_CALLED.set(true);
            var entered = ON_CLOSING_ENTERED.get();
            if (entered != null) entered.complete(null);
            var release = ON_CLOSING_RELEASE.get();
            return release != null ? release : CompletableFuture.completedFuture(null);
        }
    }

    public static final class TriggerHandler
            implements ZLinkSpotRequestHandler<
                    ClosingOrderSpot, TriggerCloseAfterBoundary, String> {
        @Override
        public CompletionStage<String> handle(
                ClosingOrderSpot spot, TriggerCloseAfterBoundary request) {
            spot.context()
                    .outbound()
                    .sendToSpot(spot.context().spotId(), new CloseAfterBoundaryPacket())
                    .submit();
            return CompletableFuture.completedFuture("ok");
        }
    }

    public static final class TriggerCloseBeforeHandler
            implements ZLinkSpotRequestHandler<
                    ClosingOrderSpot, TriggerCloseBeforeBoundary, String> {
        @Override
        public CompletionStage<String> handle(
                ClosingOrderSpot spot, TriggerCloseBeforeBoundary request) {
            spot.context()
                    .outbound()
                    .sendToSpot(spot.context().spotId(), new CloseBeforeBoundaryPacket())
                    .submit();
            return CompletableFuture.completedFuture("ok");
        }
    }

    public static final class CloseAfterBoundaryHandler
            implements ZLinkSpotPacketHandler<ClosingOrderSpot, CloseAfterBoundaryPacket> {
        @Override
        public CompletionStage<Void> handle(
                ClosingOrderSpot spot, CloseAfterBoundaryPacket message) {
            var context = (DefaultInstanceSpotContext) spot.context();
            var queue = context.ownerQueue();
            INSTANCE_QUEUE.set(queue);
            var boundary = queue.reserveRelocationTurnBoundary().orElseThrow();
            BOUNDARY.get().complete(boundary);
            CLOSE_STAGE.get().complete(spot.context().close().toCompletableFuture());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class CloseBeforeBoundaryHandler
            implements ZLinkSpotPacketHandler<ClosingOrderSpot, CloseBeforeBoundaryPacket> {
        @Override
        public CompletionStage<Void> handle(
                ClosingOrderSpot spot, CloseBeforeBoundaryPacket message) {
            var context = (DefaultInstanceSpotContext) spot.context();
            var queue = context.ownerQueue();
            INSTANCE_QUEUE.set(queue);
            CLOSE_STAGE.get().complete(spot.context().close().toCompletableFuture());
            var boundary = queue.reserveRelocationTurnBoundary().orElseThrow();
            BOUNDARY.get().complete(boundary);
            return CompletableFuture.completedFuture(null);
        }
    }
}
