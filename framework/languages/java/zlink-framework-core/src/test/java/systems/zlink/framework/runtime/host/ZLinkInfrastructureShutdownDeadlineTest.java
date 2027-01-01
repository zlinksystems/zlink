package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkInfrastructureShutdownDeadlineTest {
    private static final long WAIT_SECONDS = 30;

    @Test
    void lateInfrastructureSettlementReportsForceStopped() throws Exception {
        assertDeadlineOutcome(false, false);
    }

    @Test
    void channelExecutorDeadlineFailureReportsDeadlineExceeded() throws Exception {
        assertDeadlineOutcome(true, false);
    }

    @Test
    void lateSpotPublisherSettlementReportsForceStopped() throws Exception {
        assertDeadlineOutcome(false, true);
    }

    @Test
    void shutsDownSpotPublisherBeforeAnyQueueIsCreated(@TempDir Path directory) throws Exception {
        // Other tests can initialize the queue and register its worker access first.
        Path output = directory.resolve("publisher-shutdown.log");
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "--enable-native-access=ALL-UNNAMED",
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName())
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile())
                        .start();
        try {
            if (!child.waitFor(2 * WAIT_SECONDS, TimeUnit.SECONDS)) {
                fail("Shutdown timed out: " + output + "\n" + Files.readString(output));
            }
            assertEquals(0, child.exitValue(), Files.readString(output));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        new ZLinkInfrastructureShutdownDeadlineTest().assertDeadlineOutcome(false, true);
    }

    @Test
    void directCloseWithExpiredBudgetAndNoStoreHandoffPublishesDeadlineExceeded() throws Exception {
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        new DefaultZLinkFrameworkOptions(),
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction())) {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            var closing = runtime.closeAsync(Duration.ZERO).toCompletableFuture();
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> closing.get(3, TimeUnit.SECONDS));
            org.junit.jupiter.api.Assertions.assertInstanceOf(
                    java.util.concurrent.TimeoutException.class, failure.getCause().getCause());
            var terminal = runtime.status().terminationResult().orElseThrow();
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, terminal.reason());
        }
    }

    @Test
    void closeHandsOffUnresponsiveOwnerCleanupAndPreservesTeardownFailure() throws Exception {
        var store = new UnresponsiveCleanupStore();
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(failChannelCleanup(executor)));
        runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        store.holdCleanup = true;
        var closing = runtime.closeAsync(Duration.ofMillis(500)).toCompletableFuture();
        try {
            store.entered.get(2, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> closing.get(3, TimeUnit.SECONDS));
            assertTrue(
                    java.util.stream.Stream.concat(
                                    java.util.stream.Stream.of(failure.getCause()),
                                    java.util.Arrays.stream(failure.getCause().getSuppressed()))
                            .anyMatch(
                                    error ->
                                            error.getCause() != null
                                                    && "injected executor cleanup failure"
                                                            .equals(
                                                                    error.getCause()
                                                                            .getMessage())));
            var terminal = runtime.status().terminationResult().orElseThrow();
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, terminal.reason());
            assertEquals(0, store.disposals.get());
            assertEquals(
                    terminal,
                    runtime.shutdown(Duration.ofMillis(500))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS));
        } finally {
            store.release.complete(
                    new ZLinkStoreScanPageResult(
                            new ZLinkStoreScanPage(List.of(), null, Instant.now())));
        }
        store.disposed.get(2, TimeUnit.SECONDS);
        assertEquals(1, store.disposals.get());
    }

    @Test
    void shutdownHandsOffUnresponsiveOwnerCleanup() throws Exception {
        var store = new UnresponsiveCleanupStore();
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction())) {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            store.holdCleanup = true;
            var shutdown = runtime.shutdown(Duration.ofMillis(500)).toCompletableFuture();
            try {
                store.entered.get(2, TimeUnit.SECONDS);
                var terminal = shutdown.get(3, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, terminal.reason());
                assertEquals(0, store.disposals.get());
                int calls = store.calls.get();
                store.release.complete(
                        new ZLinkStoreScanPageResult(
                                new ZLinkStoreScanPage(
                                        List.of(),
                                        new ZLinkStoreScanCursor("late"),
                                        Instant.now())));
                store.disposed.get(2, TimeUnit.SECONDS);
                assertEquals(calls, store.calls.get());
                assertEquals(1, store.disposals.get());
                assertEquals(terminal, runtime.status().terminationResult().orElseThrow());
            } finally {
                store.release.complete(
                        new ZLinkStoreScanPageResult(
                                new ZLinkStoreScanPage(List.of(), null, Instant.now())));
            }
        }
    }

    private static final class UnresponsiveCleanupStore
            implements ZLinkLocationStore, AutoCloseable {
        private final ZLinkInMemoryProviderLocationStore inner =
                new ZLinkInMemoryProviderLocationStore();
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicInteger disposals = new AtomicInteger();
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> disposed = new CompletableFuture<>();
        private final CompletableFuture<ZLinkStoreScanResult> release = new CompletableFuture<>();
        private volatile boolean holdCleanup;

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            calls.incrementAndGet();
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            calls.incrementAndGet();
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            calls.incrementAndGet();
            if (holdCleanup && request.prefix().startsWith("authority")) {
                entered.complete(null);
                return release;
            }
            return inner.scan(request, cancellation);
        }

        @Override
        public void close() {
            disposals.incrementAndGet();
            disposed.complete(null);
        }
    }

    @Test
    void closePreservesShutdownTerminalAfterTeardownFailure() throws Exception {
        var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        new DefaultZLinkFrameworkOptions(),
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(failChannelCleanup(executor)));
        runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        var terminal =
                runtime.shutdown(Duration.ofSeconds(WAIT_SECONDS))
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
        assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, terminal.reason());
        assertDoesNotThrow(runtime::close);
        assertDoesNotThrow(runtime::close);
        assertEquals(terminal, runtime.status().terminationResult().orElseThrow());
        assertEquals(
                terminal,
                runtime.shutdown(Duration.ofSeconds(WAIT_SECONDS))
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
        assertTrue(executor.isTerminated());
    }

    @Test
    void directCloseStillPropagatesCleanupFailure() throws Exception {
        var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        new DefaultZLinkFrameworkOptions(),
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(failChannelCleanup(executor)));
        runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        var failure = assertThrows(ZLinkFrameworkShutdown.Failure.class, runtime::close);
        assertEquals("injected executor cleanup failure", failure.getCause().getMessage());
        assertTrue(executor.isTerminated());
    }

    private ExecutorService failChannelCleanup(ExecutorService executor) {
        var failure = new IllegalStateException("injected executor cleanup failure");
        return (ExecutorService)
                Proxy.newProxyInstance(
                        ExecutorService.class.getClassLoader(),
                        new Class<?>[] {ExecutorService.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("isTerminated")) return false;
                            try {
                                var result = method.invoke(executor, arguments);
                                if (method.getName().equals("awaitTermination")) throw failure;
                                return result;
                            } catch (InvocationTargetException error) {
                                throw error.getCause();
                            }
                        });
    }

    private void assertDeadlineOutcome(boolean executorDeadline, boolean spotPublisher)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        if (spotPublisher) {
            options.addRouteMesh("game")
                    .listen("inproc://c1876-host-publisher")
                    .channelName("events")
                    .client();
        }
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var waiting = new CompletableFuture<Void>();
        ExecutorService executor;
        var construction = new ZLinkFrameworkRuntimeTestAccess.Construction();
        if (spotPublisher) {
            executor =
                    new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>()) {
                        @Override
                        public boolean awaitTermination(long timeout, TimeUnit unit)
                                throws InterruptedException {
                            waiting.complete(null);
                            return super.awaitTermination(timeout, unit);
                        }
                    };
            construction.spotMulticastExecutor((ThreadPoolExecutor) executor);
        } else {
            executor =
                    observeExecutor(
                            java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor(),
                            waiting,
                            executorDeadline);
            construction.channelInfrastructureExecutor(executor);
        }
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction);
        runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        executor.execute(
                () -> {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
        CompletableFuture<ZLinkFrameworkTerminationResult> shutdown = null;
        try {
            assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            shutdown = runtime.shutdown(Duration.ofSeconds(WAIT_SECONDS)).toCompletableFuture();
            CompletableFuture.anyOf(waiting, shutdown).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(shutdown.isDone());
            runtime.hostStop.deadline.set(
                    new ZLinkDrainDeadline(Instant.EPOCH, System.nanoTime(), System::nanoTime));
        } finally {
            release.countDown();
            assertTrue(executor.awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
            if (shutdown != null) shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
            var terminal = shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertDoesNotThrow(runtime::close);
            assertDoesNotThrow(runtime::close);
            assertEquals(terminal, runtime.status().terminationResult().orElseThrow());
        }
        var result = shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
        assertEquals(ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason());
        assertEquals(ZLinkFrameworkRuntimeState.STOPPED, runtime.status().state());
        assertEquals(result, runtime.status().terminationResult().orElseThrow());
    }

    private ExecutorService observeExecutor(
            ExecutorService executor, CompletableFuture<Void> waiting, boolean deadlineFailure) {
        var firstWait = new AtomicBoolean(true);
        return (ExecutorService)
                Proxy.newProxyInstance(
                        ExecutorService.class.getClassLoader(),
                        new Class<?>[] {ExecutorService.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("awaitTermination")) {
                                if (deadlineFailure && firstWait.getAndSet(false)) return false;
                                waiting.complete(null);
                            }
                            try {
                                return method.invoke(executor, arguments);
                            } catch (InvocationTargetException error) {
                                throw error.getCause();
                            }
                        });
    }
}
