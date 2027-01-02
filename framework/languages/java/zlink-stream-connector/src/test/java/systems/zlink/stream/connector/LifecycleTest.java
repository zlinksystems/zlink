package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

final class LifecycleTest {
    @Test
    void publicLifecycleSurfaceContainsOnlyContractMethods() {
        assertThrows(
                NoSuchMethodException.class,
                () -> ZLinkStreamConnector.class.getMethod("disconnect"));
        assertThrows(
                NoSuchMethodException.class,
                () -> ZLinkStreamConnector.class.getMethod("reconnect"));
    }

    @Test
    void concurrentConnectCallsShareOneTransportAttempt() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(ZLinkStreamDispatchMode.IMMEDIATE));
            try {
                CompletableFuture<Void> first = connector.connect().submit().toCompletableFuture();
                CompletableFuture<Void> second = connector.connect().submit().toCompletableFuture();

                CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);

                assertFalse(server.hasAdditionalConnection(Duration.ofMillis(200)));
            } finally {
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void connectDuringAutomaticReconnectWaitsForThatAttempt() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnectorOptions options =
                    server.options(
                            ZLinkStreamDispatchMode.IMMEDIATE,
                            Duration.ofSeconds(1),
                            3,
                            false,
                            Duration.ofSeconds(1),
                            Duration.ofSeconds(5),
                            Duration.ofMillis(100));
            Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> realOpener =
                    ZLinkNettyTransportConnection.opener(
                            ZLinkStreamConnectorConfiguration.from(options));
            ScriptedStreamTransport.Gate reconnectGate = new ScriptedStreamTransport.Gate();
            AtomicInteger attempts = new AtomicInteger();
            ZLinkStreamConnector connector =
                    new DefaultZLinkStreamConnector(
                            options,
                            () -> {
                                if (attempts.incrementAndGet() == 2) {
                                    return reconnectGate
                                            .pause()
                                            .thenCompose(ignored -> realOpener.get());
                                }
                                return realOpener.get();
                            });
            try {
                List<ZLinkStreamConnectionState> states = new CopyOnWriteArrayList<>();
                CompletableFuture<Void> reconnecting = new CompletableFuture<>();
                CompletableFuture<Void> reconnected = new CompletableFuture<>();
                connector.onConnectionStateChanged(
                        state -> {
                            states.add(state);
                            if (state == ZLinkStreamConnectionState.RECONNECTING) {
                                reconnecting.complete(null);
                            } else if (state == ZLinkStreamConnectionState.CONNECTED
                                    && reconnecting.isDone()) {
                                reconnected.complete(null);
                            }
                            return CompletableFuture.completedFuture(null);
                        });

                ConnectorTestAwait.await(connector.connect());
                assertFalse(server.hasAdditionalConnection(Duration.ZERO));
                server.closeCurrentSocket();
                reconnecting.get(5, TimeUnit.SECONDS);
                reconnectGate.awaitEntered();

                CompletableFuture<Void> connect =
                        connector.connect().submit().toCompletableFuture();
                reconnectGate.release();
                connect.get(5, TimeUnit.SECONDS);
                reconnected.get(5, TimeUnit.SECONDS);

                assertTrue(connector.isConnected());
                assertEquals(2, attempts.get());
                assertFalse(server.hasAdditionalConnection(Duration.ofMillis(200)));
                assertEquals(
                        List.of(
                                ZLinkStreamConnectionState.CONNECTING,
                                ZLinkStreamConnectionState.CONNECTED,
                                ZLinkStreamConnectionState.RECONNECTING,
                                ZLinkStreamConnectionState.CONNECTED),
                        states);
            } finally {
                reconnectGate.release();
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void automaticReconnectFailsAfterConfiguredMaxAttempts() throws Exception {
        TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer();
        ZLinkStreamConnectorOptions options =
                server.options(
                        ZLinkStreamDispatchMode.IMMEDIATE,
                        Duration.ofSeconds(1),
                        2,
                        false,
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        Duration.ofMillis(10));
        Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> realOpener =
                ZLinkNettyTransportConnection.opener(
                        ZLinkStreamConnectorConfiguration.from(options));
        ScriptedStreamTransport.Gate reconnectGate = new ScriptedStreamTransport.Gate();
        AtomicInteger attempts = new AtomicInteger();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        options,
                        () -> {
                            if (attempts.incrementAndGet() == 2) {
                                return reconnectGate
                                        .pause()
                                        .thenCompose(ignored -> realOpener.get());
                            }
                            return realOpener.get();
                        });
        try {
            CompletableFuture<Void> reconnecting = new CompletableFuture<>();
            connector.onConnectionStateChanged(
                    state -> {
                        if (state == ZLinkStreamConnectionState.RECONNECTING) {
                            reconnecting.complete(null);
                        }
                        return CompletableFuture.completedFuture(null);
                    });
            ConnectorTestAwait.await(connector.connect());
            assertFalse(server.hasAdditionalConnection(Duration.ZERO));
            server.close();
            reconnecting.get(5, TimeUnit.SECONDS);
            reconnectGate.awaitEntered();

            CompletableFuture<Void> connect = connector.connect().submit().toCompletableFuture();
            reconnectGate.release();
            assertThrows(Exception.class, () -> connect.get(5, TimeUnit.SECONDS));

            assertEquals(ZLinkStreamConnectionState.DISCONNECTED, connector.state());
        } finally {
            reconnectGate.release();
            ConnectorTestAwait.await(connector.close());
            server.close();
        }
    }

    @Test
    void unlimitedAutomaticReconnectWaitsForALateServer() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnectorOptions options =
                    new ZLinkStreamConnectorOptions(
                            server.endpoint(),
                            ZLinkStreamDispatchMode.IMMEDIATE,
                            Duration.ofSeconds(1),
                            ZLinkStreamConnectorOptions.UNLIMITED_RECONNECT_ATTEMPTS,
                            Duration.ofMillis(100),
                            false,
                            Duration.ofSeconds(1),
                            Duration.ofSeconds(5),
                            true,
                            Duration.ofMillis(10),
                            Duration.ofMillis(20),
                            1.0);
            Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> realOpener =
                    ZLinkNettyTransportConnection.opener(
                            ZLinkStreamConnectorConfiguration.from(options));
            AtomicBoolean serverUnavailable = new AtomicBoolean();
            CountDownLatch failedReconnects = new CountDownLatch(3);
            ZLinkStreamConnector connector =
                    new DefaultZLinkStreamConnector(
                            options,
                            () -> {
                                if (serverUnavailable.get()) {
                                    failedReconnects.countDown();
                                    return CompletableFuture.failedFuture(
                                            new IOException("late server unavailable"));
                                }
                                return realOpener.get();
                            });
            try {
                CompletableFuture<Void> reconnecting = new CompletableFuture<>();
                connector.onConnectionStateChanged(
                        state -> {
                            if (state == ZLinkStreamConnectionState.RECONNECTING) {
                                reconnecting.complete(null);
                            }
                            return CompletableFuture.completedFuture(null);
                        });
                ConnectorTestAwait.await(connector.connect());
                assertFalse(server.hasAdditionalConnection(Duration.ZERO));
                serverUnavailable.set(true);
                server.closeCurrentSocket();
                reconnecting.get(5, TimeUnit.SECONDS);
                assertTrue(failedReconnects.await(5, TimeUnit.SECONDS));

                CompletableFuture<Void> connect =
                        connector.connect().submit().toCompletableFuture();
                serverUnavailable.set(false);
                connect.get(5, TimeUnit.SECONDS);

                assertTrue(connector.isConnected());
            } finally {
                serverUnavailable.set(false);
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void closeWhileAutomaticallyReconnectingKeepsConnectorClosed() throws Exception {
        TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer();
        ZLinkStreamConnectorOptions options =
                server.options(
                        ZLinkStreamDispatchMode.IMMEDIATE,
                        Duration.ofSeconds(1),
                        2,
                        false,
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        Duration.ofMillis(100));
        Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> realOpener =
                ZLinkNettyTransportConnection.opener(
                        ZLinkStreamConnectorConfiguration.from(options));
        ScriptedStreamTransport.Gate reconnectGate = new ScriptedStreamTransport.Gate();
        AtomicInteger attempts = new AtomicInteger();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        options,
                        () -> {
                            if (attempts.incrementAndGet() == 2) {
                                return reconnectGate
                                        .pause()
                                        .thenCompose(ignored -> realOpener.get());
                            }
                            return realOpener.get();
                        });
        try {
            CompletableFuture<Void> reconnecting = new CompletableFuture<>();
            connector.onConnectionStateChanged(
                    state -> {
                        if (state == ZLinkStreamConnectionState.RECONNECTING) {
                            reconnecting.complete(null);
                        }
                        return CompletableFuture.completedFuture(null);
                    });
            ConnectorTestAwait.await(connector.connect());
            assertFalse(server.hasAdditionalConnection(Duration.ZERO));
            server.close();
            reconnecting.get(5, TimeUnit.SECONDS);
            reconnectGate.awaitEntered();
            CompletableFuture<Void> reconnect = connector.connect().submit().toCompletableFuture();

            CompletableFuture<Void> close = connector.close().submit().toCompletableFuture();
            reconnectGate.release();
            close.get(5, TimeUnit.SECONDS);

            CompletionException error = assertThrows(CompletionException.class, reconnect::join);
            //  Common connector spec 32 9.2: connecting a closed connector
            //  fails with a code the caller can read.
            assertTrue(error.getCause() instanceof ZLinkStreamException);
            assertEquals(
                    ZLinkStreamErrorCode.DISCONNECTED,
                    ((ZLinkStreamException) error.getCause()).errorCode());
            assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
        } finally {
            reconnectGate.release();
            ConnectorTestAwait.await(connector.close());
            server.close();
        }
    }

    @Test
    void connectorStartsInCreatedStateBeforeFirstConnectAttempt() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(ZLinkStreamDispatchMode.MANUAL));
            try {
                assertEquals(ZLinkStreamConnectionState.CREATED, connector.state());
                assertFalse(connector.isConnected());
            } finally {
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void requestTimeoutFailsPendingRequestsWithTimeoutCause() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(ZLinkStreamDispatchMode.MANUAL));
            try {
                ConnectorTestAwait.await(connector.connect());

                CompletionException ex =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        connector
                                                .request(payload("MissingReply", "hello"))
                                                .timeout(Duration.ofMillis(10))
                                                .submit()
                                                .toCompletableFuture()
                                                .join());

                //  Spec 32 9.2: the caller reads the code, and 9 makes a reply
                //  that never arrives RequestTimeout. The TimeoutException that
                //  used to be thrown on its own is kept as the cause.
                assertTrue(ex.getCause() instanceof ZLinkStreamException);
                assertEquals(
                        ZLinkStreamErrorCode.REQUEST_TIMEOUT,
                        ((ZLinkStreamException) ex.getCause()).errorCode());
                assertTrue(ex.getCause().getCause() instanceof TimeoutException);
                assertEquals(0, connector.pendingDispatchCount());
            } finally {
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void heartbeatSendsReservedControlPing() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(
                                    ZLinkStreamDispatchMode.IMMEDIATE,
                                    Duration.ofSeconds(1),
                                    1,
                                    true,
                                    Duration.ofMillis(25),
                                    Duration.ofMillis(500),
                                    Duration.ofMillis(10)));
            try {
                ConnectorTestAwait.await(connector.connect());

                TcpStreamConnectorTestServer.ReceivedFrame frame =
                        server.readFrameAsync().get(1, TimeUnit.SECONDS);

                assertEquals(ZLinkStreamWireProtocol.KIND_CONTROL, frame.header().kind());
                assertEquals("$zlink.heartbeat.ping", frame.header().name());
                assertEquals(0, frame.payload().length);
            } finally {
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void inboundHeartbeatPingReceivesPongWhenHeartbeatDisabled() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(
                                    ZLinkStreamDispatchMode.IMMEDIATE,
                                    Duration.ofSeconds(1),
                                    1,
                                    false,
                                    Duration.ofMillis(25),
                                    Duration.ofMillis(500),
                                    Duration.ofMillis(10)));
            try {
                ConnectorTestAwait.await(connector.connect());
                server.sendAsync(control("$zlink.heartbeat.ping"), new byte[0]).join();

                TcpStreamConnectorTestServer.ReceivedFrame frame =
                        server.readFrameAsync().get(1, TimeUnit.SECONDS);

                assertEquals(ZLinkStreamWireProtocol.KIND_CONTROL, frame.header().kind());
                assertEquals("$zlink.heartbeat.pong", frame.header().name());
                assertEquals(0, frame.payload().length);
            } finally {
                ConnectorTestAwait.await(connector.close());
            }
        }
    }

    @Test
    void heartbeatTimeoutFailsPendingRequestsWithTimeoutCause() throws Exception {
        try (TcpStreamConnectorTestServer server = new TcpStreamConnectorTestServer()) {
            PausableScheduledExecutor gatedTimeouts = new PausableScheduledExecutor();
            ZLinkStreamConnector connector =
                    new DefaultZLinkStreamConnector(
                            server.options(
                                    ZLinkStreamDispatchMode.IMMEDIATE,
                                    Duration.ofSeconds(5),
                                    1,
                                    true,
                                    Duration.ofMillis(20),
                                    Duration.ofMillis(60),
                                    Duration.ofMillis(10)),
                            gatedTimeouts,
                            System::nanoTime,
                            () -> 0);
            try {
                ConnectorTestAwait.await(connector.connect());

                CompletableFuture<ZLinkStreamEncodedPayload> pending =
                        connector
                                .request(payload("MissingReply", "hello"))
                                .submit()
                                .toCompletableFuture();
                server.readFrameAsync().get(5, TimeUnit.SECONDS);
                gatedTimeouts.resume();

                CompletionException ex = assertThrows(CompletionException.class, pending::join);

                //  Spec 32 9: the heartbeat timeout drops the transport, so
                //  the operations in flight fail as Disconnected with the
                //  heartbeat timeout as the cause.
                assertTrue(ex.getCause() instanceof ZLinkStreamException);
                assertEquals(
                        ZLinkStreamErrorCode.DISCONNECTED,
                        ((ZLinkStreamException) ex.getCause()).errorCode());
                assertTrue(ex.getCause().getMessage().contains("Heartbeat"));
                assertTrue(ex.getCause().getCause() instanceof TimeoutException);
            } finally {
                gatedTimeouts.resume();
                ConnectorTestAwait.await(connector.close());
                gatedTimeouts.shutdownNow();
            }
        }
    }

    @Test
    void reconnectEnabledRejectsZeroMaxAttempts() {
        ZLinkStreamConnectorOptions options =
                new ZLinkStreamConnectorOptions(
                        URI.create("tcp://127.0.0.1:1"),
                        ZLinkStreamDispatchMode.IMMEDIATE,
                        Duration.ofMillis(100),
                        0,
                        Duration.ofMillis(100),
                        false,
                        Duration.ofMillis(25),
                        Duration.ofMillis(100),
                        true,
                        Duration.ofMillis(10),
                        Duration.ofMillis(20),
                        2.0);

        assertEquals(
                ZLinkStreamErrorCode.VALIDATION_FAILED,
                assertThrows(
                                ZLinkStreamException.class,
                                () -> ZLinkStreamConnectorFactory.create(options))
                        .errorCode());
    }

    private static ZLinkStreamEncodedPayload payload(String packetName, String body) {
        return new ZLinkStreamEncodedPayload(packetName, Message.from(body), Map.of());
    }

    private static ZLinkStreamWireProtocol.Header control(String name) {
        return new ZLinkStreamWireProtocol.Header(
                ZLinkStreamWireProtocol.KIND_CONTROL,
                ZLinkStreamWireProtocol.CODEC_RAW,
                0,
                null,
                name,
                Map.of(),
                null);
    }

    private static final class PausableScheduledExecutor implements ScheduledExecutorService {
        private final ScheduledExecutorService delegate =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "lifecycle-test-timeouts");
                            thread.setDaemon(true);
                            return thread;
                        });
        private final List<DeferredTask<?>> deferred = new ArrayList<>();
        private boolean paused = true;

        synchronized void resume() {
            if (!paused) {
                return;
            }
            paused = false;
            for (DeferredTask<?> task : deferred) {
                task.scheduleOn(delegate);
            }
            deferred.clear();
        }

        private synchronized <V> ScheduledFuture<V> enqueue(
                Supplier<ScheduledFuture<V>> scheduler) {
            if (!paused) {
                return scheduler.get();
            }
            DeferredTask<V> task = new DeferredTask<>(scheduler);
            deferred.add(task);
            return task;
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            return enqueue(() -> delegate.schedule(command, delay, unit));
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            return enqueue(() -> delegate.schedule(callable, delay, unit));
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                Runnable command, long initialDelay, long period, TimeUnit unit) {
            return enqueue(() -> delegate.scheduleAtFixedRate(command, initialDelay, period, unit));
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(
                Runnable command, long initialDelay, long delay, TimeUnit unit) {
            return enqueue(
                    () -> delegate.scheduleWithFixedDelay(command, initialDelay, delay, unit));
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public List<Runnable> shutdownNow() {
            return delegate.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return delegate.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return delegate.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.awaitTermination(timeout, unit);
        }

        @Override
        public <T> Future<T> submit(Callable<T> task) {
            return delegate.submit(task);
        }

        @Override
        public <T> Future<T> submit(Runnable task, T result) {
            return delegate.submit(task, result);
        }

        @Override
        public Future<?> submit(Runnable task) {
            return delegate.submit(task);
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks)
                throws InterruptedException {
            return delegate.invokeAll(tasks);
        }

        @Override
        public <T> List<Future<T>> invokeAll(
                Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException {
            return delegate.invokeAll(tasks, timeout, unit);
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks)
                throws InterruptedException, ExecutionException {
            return delegate.invokeAny(tasks);
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            return delegate.invokeAny(tasks, timeout, unit);
        }

        @Override
        public void execute(Runnable command) {
            delegate.execute(command);
        }

        private static final class DeferredTask<V> implements ScheduledFuture<V> {
            private final Supplier<ScheduledFuture<V>> scheduler;
            private volatile ScheduledFuture<V> actual;
            private volatile boolean cancelled;

            private DeferredTask(Supplier<ScheduledFuture<V>> scheduler) {
                this.scheduler = scheduler;
            }

            synchronized void scheduleOn(ScheduledExecutorService unused) {
                if (!cancelled) {
                    actual = scheduler.get();
                }
            }

            @Override
            public long getDelay(TimeUnit unit) {
                ScheduledFuture<V> f = actual;
                return f == null ? 0 : f.getDelay(unit);
            }

            @Override
            public int compareTo(Delayed other) {
                return Long.compare(
                        getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
            }

            @Override
            public synchronized boolean cancel(boolean mayInterruptIfRunning) {
                cancelled = true;
                ScheduledFuture<V> f = actual;
                return f == null || f.cancel(mayInterruptIfRunning);
            }

            @Override
            public boolean isCancelled() {
                ScheduledFuture<V> f = actual;
                return cancelled || (f != null && f.isCancelled());
            }

            @Override
            public boolean isDone() {
                ScheduledFuture<V> f = actual;
                return cancelled || (f != null && f.isDone());
            }

            @Override
            public V get() throws InterruptedException, ExecutionException {
                throw new UnsupportedOperationException();
            }

            @Override
            public V get(long timeout, TimeUnit unit)
                    throws InterruptedException, ExecutionException, TimeoutException {
                throw new UnsupportedOperationException();
            }
        }
    }
}
