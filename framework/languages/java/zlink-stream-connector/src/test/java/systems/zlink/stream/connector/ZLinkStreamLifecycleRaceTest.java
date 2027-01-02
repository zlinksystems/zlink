package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.stream.connector.ConnectorTestAwait.awaitCompletion;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Spec 32 §6 and Java §10: connection admission is atomic and CLOSED is terminal. */
final class ZLinkStreamLifecycleRaceTest {
    @Test
    void concurrentConnectsShareOneTransportAttempt() throws Exception {
        var opening = new ScriptedStreamTransport.Gate();
        var opens = new AtomicInteger();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        ScriptedStreamTransport.options(),
                        () -> {
                            opens.incrementAndGet();
                            var transport = new ScriptedStreamTransport(null);
                            return opening.pause().thenApply(ignored -> transport);
                        });

        try (var racer = Executors.newSingleThreadExecutor()) {
            try {
                var first = connector.connect().submit().thenApply(ignored -> connector.state());
                opening.awaitEntered();
                var second =
                        awaitCompletion(
                                racer.submit(
                                        () ->
                                                connector
                                                        .connect()
                                                        .submit()
                                                        .thenApply(ignored -> connector.state())));
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(second.toCompletableFuture().isDone());

                opening.release();
                assertEquals(1, opens.get(), "transport connect attempts");
                assertEquals(
                        ZLinkStreamConnectionState.CONNECTED,
                        awaitCompletion(first.toCompletableFuture()));
                assertEquals(
                        ZLinkStreamConnectionState.CONNECTED,
                        awaitCompletion(second.toCompletableFuture()));
                assertTrue(connector.isConnected());
            } finally {
                opening.release();
                awaitCompletion(connector.close().submit().toCompletableFuture());
            }
        }
    }

    @Test
    void receiveFailureRaceLeavesConnectorClosed() throws Exception {
        assertCloseWins(ScriptedStreamTransport::failRead, ZLinkStreamCloseReason.TRANSPORT_ERROR);
    }

    @Test
    void serverClosingRaceLeavesConnectorClosed() throws Exception {
        assertCloseWins(
                ScriptedStreamTransport::deliverServerDrain, ZLinkStreamCloseReason.SERVER_DRAIN);
    }

    private static void assertCloseWins(
            Consumer<ScriptedStreamTransport> endConnection, ZLinkStreamCloseReason reason)
            throws Exception {
        var ending = new ScriptedStreamTransport.Gate();
        var transport = new ScriptedStreamTransport(ending);
        var opens = new AtomicInteger();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        ScriptedStreamTransport.options(),
                        () -> {
                            opens.incrementAndGet();
                            return CompletableFuture.completedFuture(transport);
                        });
        try (var racers = Executors.newFixedThreadPool(2)) {
            try {
                awaitCompletion(connector.connect().submit().toCompletableFuture());
                assertEquals(1, opens.get(), "transport connect attempts before failure");
                var disconnected = new CompletableFuture<ZLinkStreamDisconnected>();
                var disconnects = new AtomicInteger();
                connector.onDisconnected(
                        event -> {
                            disconnects.incrementAndGet();
                            disconnected.complete(event);
                            return CompletableFuture.completedFuture(null);
                        });

                var receiving = racers.submit(() -> endConnection.accept(transport));
                // The receive path has detached the transport. Its close must finish before
                // reconnectOrDisconnect can apply the reconnect policy.
                ending.awaitEntered();
                assertFalse(connector.isConnected());

                var closing = racers.submit(() -> connector.close().submit().toCompletableFuture());
                awaitCompletion(awaitCompletion(closing));
                assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());

                ending.release();
                awaitCompletion(receiving);
                assertEquals(reason, awaitCompletion(disconnected).closeReason());
                assertEquals(1, disconnects.get(), "disconnect callbacks");
                assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
                assertFalse(connector.isConnected());
                assertEquals(Optional.of(reason), connector.closeReason());

                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        awaitCompletion(
                                                connector
                                                        .connect()
                                                        .submit()
                                                        .toCompletableFuture()));
                assertEquals(
                        ZLinkStreamErrorCode.DISCONNECTED,
                        assertInstanceOf(ZLinkStreamException.class, failure.getCause())
                                .errorCode());
                assertEquals(1, opens.get(), "transport connect attempts");
            } finally {
                ending.release();
                awaitCompletion(connector.close().submit().toCompletableFuture());
            }
        }
    }

    @Test
    void closeCancelsPendingReconnectTimer() throws Exception {
        var scheduler = new ManualScheduler();
        var firstTransport = new ScriptedStreamTransport(null);
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        reconnectOptions(3),
                        scheduler,
                        System::nanoTime,
                        () -> 0,
                        () -> CompletableFuture.completedFuture(firstTransport));

        try {
            awaitCompletion(connector.connect().submit().toCompletableFuture());
            int beforeDrop = scheduler.tasks().size();
            firstTransport.deliverServerDrain();

            assertEquals(beforeDrop + 1, scheduler.tasks().size(), "reconnect timer scheduled");
            var reconnectTask = scheduler.tasks().get(beforeDrop);
            assertFalse(reconnectTask.isCancelled(), "reconnect timer active before close");

            awaitCompletion(connector.close().submit().toCompletableFuture());
            assertTrue(reconnectTask.isCancelled(), "close must cancel pending reconnect timer");
            assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
        } finally {
            awaitCompletion(connector.close().submit().toCompletableFuture());
        }
    }

    @Test
    void closeWhileArmingReconnectDeadlinePreventsTransportOpen() throws Exception {
        var scheduler = new ManualScheduler();
        var first = new ScriptedStreamTransport(null);
        var opens = new AtomicInteger();
        var reasons = new CopyOnWriteArrayList<ZLinkStreamCloseReason>();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        reconnectOptions(1),
                        scheduler,
                        System::nanoTime,
                        () -> 0,
                        () -> {
                            opens.incrementAndGet();
                            return CompletableFuture.completedFuture(first);
                        });
        connector.onDisconnected(
                event -> {
                    reasons.add(event.closeReason());
                    return CompletableFuture.completedFuture(null);
                });
        try {
            awaitCompletion(connector.connect().submit().toCompletableFuture());
            int timer = scheduler.tasks().size();
            first.deliverServerDrain();
            scheduler.onSchedule = () -> connector.close().submit();
            scheduler.tasks().get(timer).run();
            awaitCompletion(connector.close().submit().toCompletableFuture());
            assertEquals(1, opens.get());
            assertEquals(List.of(ZLinkStreamCloseReason.SERVER_DRAIN), reasons);
            assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
        } finally {
            awaitCompletion(connector.close().submit().toCompletableFuture());
        }
    }

    @Test
    void closeDuringExhaustedReconnectDoesNotNotifyDisconnected() throws Exception {
        assertNoPostCloseNotificationOrReschedule(1, true);
        assertNoPostCloseNotificationOrReschedule(1, false);
    }

    @Test
    void closeDuringInFlightReconnectDoesNotScheduleNextAttempt() throws Exception {
        assertNoPostCloseNotificationOrReschedule(3, true);
        assertNoPostCloseNotificationOrReschedule(3, false);
    }

    private static void assertNoPostCloseNotificationOrReschedule(
            int maxReconnectAttempts, boolean cancellableOpening) throws Exception {
        var scheduler = new ManualScheduler();
        var firstTransport = new ScriptedStreamTransport(null);
        var reconnectEntered = new CompletableFuture<Void>();
        var reconnectOpening =
                new CompletableFuture<ZLinkStreamTransportConnection>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return cancellableOpening && super.cancel(mayInterruptIfRunning);
                    }
                };
        var lateTransport = new ScriptedStreamTransport(null);
        var opens = new AtomicInteger();

        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        reconnectOptions(maxReconnectAttempts),
                        scheduler,
                        System::nanoTime,
                        () -> 0,
                        () -> {
                            int attempt = opens.incrementAndGet();
                            if (attempt == 1) {
                                return CompletableFuture.completedFuture(firstTransport);
                            }
                            reconnectEntered.complete(null);
                            return reconnectOpening;
                        });

        var disconnects = new CopyOnWriteArrayList<ZLinkStreamCloseReason>();
        connector.onDisconnected(
                event -> {
                    disconnects.add(event.closeReason());
                    return CompletableFuture.completedFuture(null);
                });

        try {
            awaitCompletion(connector.connect().submit().toCompletableFuture());
            int beforeDrop = scheduler.tasks().size();
            firstTransport.deliverServerDrain();
            assertEquals(List.of(ZLinkStreamCloseReason.SERVER_DRAIN), disconnects);
            assertEquals(beforeDrop + 1, scheduler.tasks().size(), "reconnect timer scheduled");

            scheduler.tasks().get(beforeDrop).run();
            awaitCompletion(reconnectEntered);
            assertEquals(2, opens.get(), "reconnect attempt entered openTransport");

            awaitCompletion(connector.close().submit().toCompletableFuture());
            assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
            int scheduledAfterClose = scheduler.tasks().size();

            if (cancellableOpening) {
                assertTrue(reconnectOpening.isCancelled());
            } else {
                reconnectOpening.complete(lateTransport);
                assertFalse(lateTransport.isOpen(), "late transport must be closed");
            }

            assertEquals(
                    List.of(ZLinkStreamCloseReason.SERVER_DRAIN),
                    disconnects,
                    "no disconnect callback after close");
            assertEquals(
                    Optional.of(ZLinkStreamCloseReason.SERVER_DRAIN),
                    connector.closeReason(),
                    "closeReason must not be overwritten after close");
            assertEquals(
                    scheduledAfterClose,
                    scheduler.tasks().size(),
                    "no reconnect timer scheduled after close");
            assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
        } finally {
            reconnectOpening.completeExceptionally(new IOException("cleanup"));
            awaitCompletion(connector.close().submit().toCompletableFuture());
        }
    }

    private static ZLinkStreamConnectorOptions reconnectOptions(int maxReconnectAttempts) {
        return new ZLinkStreamConnectorOptions(
                URI.create("tcp://127.0.0.1:1"),
                ZLinkStreamDispatchMode.IMMEDIATE,
                Duration.ofSeconds(30),
                maxReconnectAttempts,
                Duration.ofSeconds(5),
                false,
                Duration.ofSeconds(1),
                Duration.ofSeconds(5),
                true,
                Duration.ofMillis(100),
                Duration.ofMillis(500),
                2.0);
    }

    private static final class ManualScheduler extends AbstractExecutorService
            implements ScheduledExecutorService {
        private final List<ManualScheduledFuture<?>> tasks = new CopyOnWriteArrayList<>();

        private Runnable onSchedule;

        List<ManualScheduledFuture<?>> tasks() {
            return tasks;
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            return schedule(Executors.callable(command), delay, unit);
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            var task = new ManualScheduledFuture<>(callable);
            tasks.add(task);
            if (onSchedule != null) {
                Runnable action = onSchedule;
                onSchedule = null;
                action.run();
            }
            return task;
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                Runnable command, long initialDelay, long period, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(
                Runnable command, long initialDelay, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void shutdown() {}

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }
    }

    private static final class ManualScheduledFuture<V> extends FutureTask<V>
            implements ScheduledFuture<V> {
        ManualScheduledFuture(Callable<V> callable) {
            super(callable);
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return 0;
        }

        @Override
        public int compareTo(Delayed other) {
            return 0;
        }
    }
}
