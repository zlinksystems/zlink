package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.testsupport.ZLinkHostServing;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Verifies the centralized shutdown termination reason rule through the public {@link
 * ZLinkFrameworkRuntime#shutdown(Duration)} path (05-host-relocation-flow.ko.md §14): handed-off
 * Store call -> TeardownFailed, else expired deadline -> DeadlineExceeded, else TeardownFailed.
 */
final class ZLinkShutdownTerminationReasonTest {
    private static final long WAIT_SECONDS = 15;
    private static final Duration LONG_DEADLINE = Duration.ofSeconds(15);
    private static final Duration SHORT_DEADLINE = Duration.ofMillis(80);

    /**
     * For a step that must start before the deadline: a busy machine can take 80 ms to reach it.
     */
    private static final Duration STEP_DEADLINE = Duration.ofSeconds(1);

    private static volatile SpotProbe activeProbe;

    @Test
    void normalShutdownReturnsStoppedNone() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(new ZLinkInMemoryProviderLocationStore());
        options.addClientServerChannel("normal-cs-" + UUID.randomUUID())
                .server()
                .listen(0)
                .addRequestHandler(EchoHandler.class, String.class, String.class);
        options.addRouteMesh("normal-mesh-" + UUID.randomUUID())
                .listen("inproc://normal-mesh-" + UUID.randomUUID());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkHostServing.await(runtime);
            var result =
                    runtime.shutdown(LONG_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        }
    }

    @Test
    void drainingPublicationFailureBeforeDeadlineReportsTeardownFailed() throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        options.addClientServerChannel("marker-cs-" + UUID.randomUUID())
                .server()
                .listen(0)
                .addRequestHandler(EchoHandler.class, String.class, String.class);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkHostServing.await(runtime);
            store.failDrainingWrite.set(true);
            var result =
                    runtime.shutdown(LONG_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        }
    }

    @Test
    void drainingPublicationHandedOffStoreCallReportsTeardownFailed() throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        options.addClientServerChannel("marker-cs-" + UUID.randomUUID())
                .server()
                .listen(0)
                .addRequestHandler(EchoHandler.class, String.class, String.class);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkHostServing.await(runtime);
            store.holdDrainingWrite.set(true);
            var shutdown = runtime.shutdown(STEP_DEADLINE).toCompletableFuture();
            try {
                store.drainingWriteEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                var result = shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
                assertEquals(result, runtime.status().terminationResult().orElseThrow());
            } finally {
                store.releaseDrainingWrite.complete(new ZLinkStoreWriteConflict(Instant.now()));
            }
        }
    }

    @Test
    void synchronousDrainStartFailureBeforeDeadlineReportsTeardownFailed() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(new ZLinkInMemoryProviderLocationStore());
        options.addRouteMesh("sync-drain-" + UUID.randomUUID())
                .listen("inproc://sync-drain-" + UUID.randomUUID());
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, meshAdapterProvider(true, new CompletableFuture<>()))) {
            ZLinkHostServing.await(runtime);
            var result =
                    runtime.shutdown(LONG_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        }
    }

    @Test
    void ownerCleanupFailureBeforeDeadlineReportsTeardownFailed() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(new ZLinkInMemoryProviderLocationStore());
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(
                                        failChannelCleanup(
                                                executor,
                                                new IllegalStateException(
                                                        "injected executor cleanup failure"))))) {
            ZLinkHostServing.await(runtime);
            var result =
                    runtime.shutdown(LONG_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        }
    }

    @Test
    void ownerCleanupHandedOffStoreCallReportsTeardownFailed() throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkHostServing.await(runtime);
            store.holdAuthorityScan.set(true);
            var shutdown = runtime.shutdown(STEP_DEADLINE).toCompletableFuture();
            try {
                store.authorityScanEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                var result = shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
                assertEquals(result, runtime.status().terminationResult().orElseThrow());
            } finally {
                store.releaseAuthorityScan.complete(
                        new ZLinkStoreScanPageResult(
                                new ZLinkStoreScanPage(List.of(), null, Instant.now())));
            }
        }
    }

    @Test
    void ownerCleanupFailureAfterDeadlineWithoutHandoffReportsDeadlineExceeded() throws Exception {
        var deadlineFired = new CompletableFuture<Void>();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(new ZLinkInMemoryProviderLocationStore());
        options.addRouteMesh("owner-after-" + UUID.randomUUID())
                .listen("inproc://owner-after-" + UUID.randomUUID());
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        meshAdapterProvider(false, deadlineFired),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(
                                        failChannelCleanupAfter(executor, deadlineFired)))) {
            ZLinkHostServing.await(runtime);
            var result =
                    runtime.shutdown(SHORT_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        }
    }

    @Test
    void forceStopAfterDeadlineWithCloseFailureAndNoHandoffReportsDeadlineExceeded()
            throws Exception {
        exerciseForceStopAfterDeadline(false);
    }

    @Test
    void forceStopAfterDeadlineWithHandedOffStoreCallReportsTeardownFailed() throws Exception {
        exerciseForceStopAfterDeadline(true);
    }

    private void exerciseForceStopAfterDeadline(boolean handoff) throws Exception {
        var probe = new SpotProbe();
        activeProbe = probe;
        var deadlineFired = new CompletableFuture<Void>();
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        if (handoff) {
            options.addClientServerChannel("marker-cs-" + UUID.randomUUID())
                    .server()
                    .listen(0)
                    .addRequestHandler(EchoHandler.class, String.class, String.class);
        }
        String meshName = "force-stop-" + UUID.randomUUID();
        options.addRouteMesh(meshName)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from("node-" + UUID.randomUUID()))
                .objects()
                .server()
                .addSpotFactory("target", TargetSpot.class, factory -> factory.disableRelocation())
                .addSpotFactory("source", SourceSpot.class, factory -> factory.disableRelocation());
        var construction = new ZLinkFrameworkRuntimeTestAccess.Construction();
        if (!handoff) {
            // Avoid combining ClientServer's live receive loop with a proxy throwing before
            // ZLinkChannelRuntime.closeCore's finally block closes receiveLoops.
            var executor = Executors.newVirtualThreadPerTaskExecutor();
            construction.channelInfrastructureExecutor(
                    failChannelCleanupAfter(executor, deadlineFired));
        }
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        meshAdapterProvider(false, deadlineFired),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction);
        CompletableFuture<ZLinkFrameworkTerminationResult> shutdown = null;
        try {
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
            probe.target =
                    runtime.spotManager()
                            .create("target")
                            .inMesh(meshName)
                            .submit()
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS)
                            .spot()
                            .spotId();
            runtime.spotManager()
                    .create("source")
                    .inMesh(meshName)
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            probe.entered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            if (handoff) {
                store.holdDrainingWrite.set(true);
            }
            shutdown =
                    runtime.shutdown(handoff ? STEP_DEADLINE : SHORT_DEADLINE)
                            .toCompletableFuture();
            if (handoff) {
                store.drainingWriteEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            runtime.hostStop.forced().get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(!shutdown.isDone());
            probe.release.complete("late reply");
            var result = shutdown.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(
                    handoff
                            ? ZLinkFrameworkTerminationReason.TEARDOWN_FAILED
                            : ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED,
                    result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        } finally {
            store.releaseDrainingWrite.complete(new ZLinkStoreWriteConflict(Instant.now()));
            probe.release.complete("late reply");
            if (shutdown != null && shutdown.isDone()) {
                runtime.close();
            } else if (shutdown == null) {
                runtime.close();
            }
        }
    }

    @Test
    void preDeadlineTimeoutExceptionReportsTeardownFailed() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(new ZLinkInMemoryProviderLocationStore());
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(
                                        failChannelCleanup(
                                                executor,
                                                new CompletionException(
                                                        new TimeoutException(
                                                                "unrelated inner timeout")))))) {
            ZLinkHostServing.await(runtime);
            var result =
                    runtime.shutdown(LONG_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        }
    }

    @Test
    void preDeadlineFailureLatchesTeardownFailedEvenIfTeardownRunsPastDeadline() throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        options.addClientServerChannel("marker-cs-" + UUID.randomUUID())
                .server()
                .listen(0)
                .addRequestHandler(EchoHandler.class, String.class, String.class);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        var firstWait = new AtomicBoolean(true);
        var slowExecutor =
                (ExecutorService)
                        Proxy.newProxyInstance(
                                ExecutorService.class.getClassLoader(),
                                new Class<?>[] {ExecutorService.class},
                                (proxy, method, args) -> {
                                    try {
                                        Object out = method.invoke(executor, args);
                                        if (method.getName().equals("awaitTermination")
                                                && firstWait.getAndSet(false)) {
                                            release.countDown();
                                        }
                                        return out;
                                    } catch (InvocationTargetException error) {
                                        throw error.getCause();
                                    }
                                });
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(slowExecutor))) {
            ZLinkHostServing.await(runtime);
            executor.execute(
                    () -> {
                        entered.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    });
            assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            store.failDrainingWrite.set(true);
            var result =
                    runtime.shutdown(STEP_DEADLINE)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, result.reason());
            assertEquals(result, runtime.status().terminationResult().orElseThrow());
        } finally {
            release.countDown();
        }
    }

    private static void configureQuietLease(DefaultZLinkFrameworkOptions options) {
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofSeconds(30));
        options.configureLocations().setOwnerLeaseTtl(Duration.ofSeconds(60));
        options.configureLocations().setOwnerIsolationTimeout(Duration.ofMinutes(2));
    }

    private static ExecutorService failChannelCleanup(
            ExecutorService executor, RuntimeException failure) {
        return (ExecutorService)
                Proxy.newProxyInstance(
                        ExecutorService.class.getClassLoader(),
                        new Class<?>[] {ExecutorService.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("isTerminated")) return false;
                            try {
                                var result = method.invoke(executor, args);
                                if (method.getName().equals("awaitTermination")) throw failure;
                                return result;
                            } catch (InvocationTargetException error) {
                                throw error.getCause();
                            }
                        });
    }

    private static ExecutorService failChannelCleanupAfter(
            ExecutorService executor, CompletableFuture<Void> condition) {
        var failure = new IllegalStateException("injected executor cleanup failure");
        return (ExecutorService)
                Proxy.newProxyInstance(
                        ExecutorService.class.getClassLoader(),
                        new Class<?>[] {ExecutorService.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("isTerminated")) return false;
                            try {
                                var result = method.invoke(executor, args);
                                if (method.getName().equals("awaitTermination")) {
                                    condition.get(WAIT_SECONDS, TimeUnit.SECONDS);
                                    throw failure;
                                }
                                return result;
                            } catch (InvocationTargetException error) {
                                throw error.getCause();
                            }
                        });
    }

    private static ZLinkBackendAdapterProvider meshAdapterProvider(
            boolean failDrainStart, CompletableFuture<Void> cancelObserved) {
        var delegate = new ZLinkJavaBackendAdapterFactory();
        return new ZLinkBackendAdapterProvider() {
            @Override
            public ZLinkChannelBackendAdapter createChannelAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createChannelAdapter(options);
            }

            @Override
            public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
                return delegate.createSpotAdapter(options);
            }

            @Override
            public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
                ZLinkMeshBackendAdapter adapter = delegate.createMeshAdapter(options);
                return (context, meshName) -> {
                    ZLinkInternalMeshNode node = adapter.createMeshNode(context, meshName);
                    return (ZLinkInternalMeshNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalMeshNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalMeshNode.class},
                                    (proxy, method, args) -> {
                                        if (failDrainStart
                                                && method.getName().equals("markServiceDraining")) {
                                            throw new IllegalStateException("drain start failed");
                                        }
                                        if (method.getName().equals("cancelPendingOperations")) {
                                            cancelObserved.complete(null);
                                        }
                                        try {
                                            return method.invoke(node, args);
                                        } catch (InvocationTargetException error) {
                                            throw error.getCause();
                                        }
                                    });
                };
            }

            @Override
            public ZLinkStreamBackendAdapter createStreamAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createStreamAdapter(options);
            }

            @Override
            public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createMonitoringAdapter(options);
            }
        };
    }

    public static final class EchoHandler implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    static final class SpotProbe {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<String> release = new CompletableFuture<>();
        String target;
    }

    public record HoldRequest(String value) {}

    public static final class TargetSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public TargetSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(HoldHandler.class);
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

    public static final class SourceSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;
        private ZLinkTimer timer;

        public SourceSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return context.addTimer("request", Duration.ofMillis(10), RequestTimer.class, null)
                    .thenAccept(created -> timer = created);
        }
    }

    public static final class HoldHandler
            implements ZLinkSpotRequestHandler<TargetSpot, HoldRequest, String> {
        @Override
        public CompletionStage<String> handle(TargetSpot spot, HoldRequest request) {
            SpotProbe probe = activeProbe;
            probe.entered.complete(null);
            return probe.release;
        }
    }

    public static final class RequestTimer implements ZLinkSpotTimerHandler<SourceSpot> {
        @Override
        public CompletionStage<Void> handle(SourceSpot spot, ZLinkTimerTick tick) {
            SpotProbe probe = activeProbe;
            spot.timer.cancel();
            return spot.context()
                    .outbound()
                    .requestToSpot(probe.target, new HoldRequest("hold"))
                    .submit(String.class)
                    .handle((reply, error) -> null);
        }
    }

    private static final class ControlledStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore inner =
                new ZLinkInMemoryProviderLocationStore();
        final AtomicBoolean failDrainingWrite = new AtomicBoolean();
        final AtomicBoolean holdDrainingWrite = new AtomicBoolean();
        final AtomicBoolean holdAuthorityScan = new AtomicBoolean();
        final CompletableFuture<Void> drainingWriteEntered = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreWriteResult> releaseDrainingWrite =
                new CompletableFuture<>();
        final CompletableFuture<Void> authorityScanEntered = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreScanResult> releaseAuthorityScan =
                new CompletableFuture<>();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean matches =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().value().contains("marker-cs"));
            if (matches) {
                if (failDrainingWrite.get()) {
                    return CompletableFuture.failedFuture(
                            new IllegalArgumentException("draining publication failed"));
                }
                if (holdDrainingWrite.get()) {
                    drainingWriteEntered.complete(null);
                    return releaseDrainingWrite;
                }
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            if (holdAuthorityScan.get() && request.prefix().startsWith("authority")) {
                authorityScanEntered.complete(null);
                return releaseAuthorityScan;
            }
            return inner.scan(request, cancellation);
        }
    }
}
