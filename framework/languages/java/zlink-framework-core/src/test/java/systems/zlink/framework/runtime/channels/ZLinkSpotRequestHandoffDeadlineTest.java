package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceCompletionDispatcher;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Duration;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ZLinkSpotRequestHandoffDeadlineTest {
    private static final String CHANNEL = "play.route";
    private static final String SPOT = "room-spot";
    private static final String REPLY = "reply";
    private static final String REPLY_JSON = "\"reply\"";
    private static final Duration REQUEST_TIMEOUT = Duration.ofMillis(300);
    private static final long CLEANUP_SECONDS = 5;

    @Test
    void retainsOneEntryWhileSelectorIsBlocked() throws Exception {
        try (var reply = Message.from(REPLY_JSON);
                var fixture = new Fixture(reply)) {
            fixture.startHandoff();
            assertEquals(
                    1,
                    fixture.runtime.spotRequestOperations().pendingCount(),
                    "The pending entry must survive handoff");
        }
    }

    @Test
    void lookupCompletionDoesNotWaitForSelector() throws Exception {
        try (var reply = Message.from(REPLY_JSON);
                var fixture = new Fixture(reply)) {
            fixture.startHandoff();
            fixture.lookupProbe.get(1, TimeUnit.SECONDS);
            Thread worker = fixture.handoffCompletionWorker.getNow(null);
            if (worker != null) assertCompletionWorkerReturns(worker);
        }
    }

    @Test
    void reportsDeadlineExceededAfterSelectorIsReleasedPastDeadline() throws Exception {
        try (var reply = Message.from(REPLY_JSON);
                var fixture = new Fixture(reply)) {
            var terminal = fixture.startHandoff();
            fixture.expireDeadline();
            fixture.releaseSelector.complete(null);
            assertDeadlineExceeded(
                    assertThrows(
                            ExecutionException.class,
                            () -> terminal.get(CLEANUP_SECONDS, TimeUnit.SECONDS)));
            assertEquals(0, fixture.runtime.spotRequestOperations().pendingCount());
        }
    }

    @Test
    void repliesWhenSelectorIsReleasedBeforeDeadline() throws Exception {
        try (var reply = Message.from(REPLY_JSON);
                var fixture = new Fixture(reply)) {
            var terminal = fixture.startHandoff();
            // Keep the request clock fixed through the reply to isolate the release ordering.
            fixture.releaseSelector.complete(null);
            assertEquals(REPLY, terminal.get(CLEANUP_SECONDS, TimeUnit.SECONDS));
        }
    }

    private static void assertCompletionWorkerReturns(Thread worker) throws TimeoutException {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (System.nanoTime() < limit) {
            var stack = Arrays.asList(worker.getStackTrace());
            if (stack.stream()
                    .noneMatch(
                            frame ->
                                    frame.getClassName()
                                            .equals(SpotTransportAddressResolver.class.getName())))
                return;
            assertFalse(
                    stack.stream()
                            .anyMatch(
                                    frame ->
                                            frame.getClassName()
                                                            .equals(ZLinkStateLane.class.getName())
                                                    && frame.getMethodName().equals("awaitTurn")),
                    () -> worker.getName() + " is waiting in ZLinkStateLane.awaitTurn");
            Thread.yield();
        }
        throw new TimeoutException(worker.getName() + " did not return from the lookup completion");
    }

    private static void assertDeadlineExceeded(ExecutionException failure) {
        var terminal = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, terminal.kind());
    }

    private static final class Fixture implements AutoCloseable {
        final CompletableFuture<Optional<SpotTransportAddress>> lookup = new CompletableFuture<>();
        final ZLinkChannelRuntime runtime;
        final CountDownLatch selectorEntered = new CountDownLatch(1);
        final CompletableFuture<Void> releaseSelector = new CompletableFuture<>();
        final CompletableFuture<Void> lookupProbe = new CompletableFuture<>();
        final CompletableFuture<Thread> handoffCompletionWorker = new CompletableFuture<>();
        private final ExecutorService lookupExecutor = Executors.newSingleThreadExecutor();
        private volatile long requestClock;

        Fixture(Message reply) {
            runtime =
                    ZLinkChannelRuntimeTest.spotRequestRuntime(
                            CHANNEL, ignored -> lookup, reply, this::nanoTime);
        }

        private long nanoTime() {
            // Observe the worker if the registry dispatches lookup completion off the lookup
            // executor.
            if (ZLinkServiceCompletionDispatcher.isCurrentCompletion()) {
                handoffCompletionWorker.complete(Thread.currentThread());
            }
            return requestClock;
        }

        void expireDeadline() {
            requestClock = REQUEST_TIMEOUT.toNanos() + 1;
        }

        CompletableFuture<String> startHandoff() throws Exception {
            var terminal =
                    runtime.requestToSpot(SPOT, "request")
                            .timeout(REQUEST_TIMEOUT)
                            .submit(String.class)
                            .toCompletableFuture();
            assertEquals(
                    1,
                    runtime.spotRequestOperations().pendingCount(),
                    "The unresolved lookup must be registered before blocking the selector");

            var lane = runtime.channelSocketRegistry().operationLane();
            assertTrue(
                    lane.tryPost(
                            () -> {
                                selectorEntered.countDown();
                                return releaseSelector;
                            }),
                    "The selector lane must accept the blocking turn");
            assertTrue(
                    selectorEntered.await(CLEANUP_SECONDS, TimeUnit.SECONDS),
                    "The selector turn must be blocked before resolving the address");
            lookupExecutor.execute(
                    () ->
                            lookup.complete(
                                    Optional.of(
                                            new SpotTransportAddress(
                                                    CHANNEL,
                                                    RoutingId.from("play-node"),
                                                    SPOT,
                                                    1L,
                                                    ZLinkSpotKind.USER))));
            lookupExecutor.execute(() -> lookupProbe.complete(null));

            // The fixed clock prevents the maintenance visit from entering this FIFO.
            long setupLimit = System.nanoTime() + TimeUnit.SECONDS.toNanos(CLEANUP_SECONDS);
            while (ZLinkStateLaneTestAccess.queuedTurnCount(lane) == 0
                    && System.nanoTime() < setupLimit) {
                Thread.yield();
            }
            assertTrue(
                    ZLinkStateLaneTestAccess.queuedTurnCount(lane) > 0,
                    "The transport selector turn must be queued before the request deadline");
            return terminal;
        }

        @Override
        public void close() {
            try (lookupExecutor;
                    runtime) {
                releaseSelector.complete(null);
                lookup.cancel(false);
            }
        }
    }
}
