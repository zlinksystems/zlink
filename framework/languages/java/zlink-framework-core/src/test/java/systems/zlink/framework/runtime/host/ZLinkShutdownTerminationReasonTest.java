package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.framework.ZLinkMessageContext;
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
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies the centralized shutdown termination reason rule (05-host-relocation-flow.ko.md §14):
 * handed-off Store call -> TeardownFailed, else expired deadline -> DeadlineExceeded, else
 * TeardownFailed.
 */
final class ZLinkShutdownTerminationReasonTest {
    private static final long WAIT_SECONDS = 15;
    private static final long DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(60);

    enum Case {
        PRE_DEADLINE(ZLinkTerminationReason.TEARDOWN_FAILED),
        POST_DEADLINE(ZLinkTerminationReason.DEADLINE_EXCEEDED),
        HANDED_OFF(ZLinkTerminationReason.TEARDOWN_FAILED);

        final ZLinkTerminationReason expected;

        Case(ZLinkTerminationReason expected) {
            this.expected = expected;
        }
    }

    @ParameterizedTest
    @EnumSource(Case.class)
    void synchronousDrainStartFailureClassifiesBySingleRule(Case scenario) throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        options.addRouteMesh("sync-drain-" + UUID.randomUUID())
                .listen("inproc://sync-drain-" + UUID.randomUUID());
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(options, failingDrainStartProvider());
        try {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            var fakeNow = installFakeDeadline(runtime, scenario);
            var activeCall = scenario == Case.HANDED_OFF ? holdStoreCall(runtime, store) : null;
            try {
                if (scenario == Case.HANDED_OFF) {
                    runtime.registration.locations().expireStores();
                }
                var completion = new CompletableFuture<ZLinkTerminationResult>();
                runtime.activeTermination.set(completion);
                runtime.startTermination(completion, null);
                var terminal = completion.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(ZLinkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
                assertEquals(scenario.expected, terminal.reason());
                assertTrue(fakeNow.get() >= 0);
            } finally {
                releaseStoreCall(activeCall);
            }
        } finally {
            closeIgnoringExpectedFailure(runtime);
        }
    }

    @ParameterizedTest
    @EnumSource(Case.class)
    void markerPublishedFailureClassifiesBySingleRule(Case scenario) throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        options.addClientServerChannel("marker-cs-" + UUID.randomUUID())
                .server()
                .listen(0)
                .addRequestHandler(EchoHandler.class, String.class, String.class);
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
        try {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            installFakeDeadline(runtime, scenario);
            if (scenario == Case.PRE_DEADLINE) {
                store.failDrainingWrite.set(true);
            } else if (scenario == Case.POST_DEADLINE) {
                // Expire with no active Store calls: subsequent markDraining() submission fails
                // with ZLinkStoreLifetime.Handoff (CancellationException) and handedOff == false.
                runtime.registration.locations().expireStores();
                assertFalse(runtime.registration.locations().handedOffStoreCalls());
            } else {
                store.holdDrainingWrite.set(true);
            }
            var completion = new CompletableFuture<ZLinkTerminationResult>();
            runtime.activeTermination.set(completion);
            runtime.startTermination(completion, null);
            try {
                if (scenario == Case.HANDED_OFF) {
                    store.drainingWriteEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    runtime.registration.locations().expireStores();
                    assertTrue(runtime.registration.locations().handedOffStoreCalls());
                }
                var terminal = completion.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(ZLinkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
                assertEquals(scenario.expected, terminal.reason());
                if (scenario == Case.POST_DEADLINE) {
                    assertFalse(runtime.registration.locations().handedOffStoreCalls());
                }
            } finally {
                store.releaseDrainingWrite.complete(new ZLinkStoreWriteConflict(Instant.now()));
            }
        } finally {
            closeIgnoringExpectedFailure(runtime);
        }
    }

    @ParameterizedTest
    @EnumSource(Case.class)
    void ownerCleanupFailureClassifiesBySingleRule(Case scenario) throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(failChannelCleanup(executor)));
        try {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            installFakeDeadline(runtime, scenario);
            var activeCall = scenario == Case.HANDED_OFF ? holdStoreCall(runtime, store) : null;
            try {
                if (scenario == Case.HANDED_OFF) {
                    runtime.registration.locations().expireStores();
                }
                runtime.completeDrainOnTeardownThread();
                var result = runtime.drained.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(
                        scenario.expected == ZLinkTerminationReason.DEADLINE_EXCEEDED
                                ? ZLinkFrameworkRuntime.InternalDrainForceReason.DEADLINE_EXCEEDED
                                : ZLinkFrameworkRuntime.InternalDrainForceReason.TEARDOWN_FAILED,
                        ((ZLinkFrameworkRuntime.InternalForceStopped) result).reason());
            } finally {
                releaseStoreCall(activeCall);
            }
        } finally {
            closeIgnoringExpectedFailure(runtime);
        }
    }

    @ParameterizedTest
    @EnumSource(Case.class)
    void forceStopOnTeardownThreadWithCloseFailureClassifiesBySingleRule(Case scenario)
            throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(failChannelCleanup(executor)));
        try {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            installFakeDeadline(runtime, scenario);
            var activeCall = scenario == Case.HANDED_OFF ? holdStoreCall(runtime, store) : null;
            try {
                if (scenario == Case.HANDED_OFF) {
                    runtime.registration.locations().expireStores();
                }
                var failure =
                        scenario == Case.POST_DEADLINE
                                ? null
                                : new IllegalStateException("pre-deadline failure");
                runtime.forceStop(failure);
                var result = runtime.drained.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(
                        scenario.expected == ZLinkTerminationReason.DEADLINE_EXCEEDED
                                ? ZLinkFrameworkRuntime.InternalDrainForceReason.DEADLINE_EXCEEDED
                                : ZLinkFrameworkRuntime.InternalDrainForceReason.TEARDOWN_FAILED,
                        ((ZLinkFrameworkRuntime.InternalForceStopped) result).reason());
            } finally {
                releaseStoreCall(activeCall);
            }
        } finally {
            closeIgnoringExpectedFailure(runtime);
        }
    }

    @Test
    void preDeadlineForceStopLatchesTeardownFailedEvenIfDeadlineExpiresDuringTeardown()
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        var blockedExecutor =
                (ExecutorService)
                        Proxy.newProxyInstance(
                                ExecutorService.class.getClassLoader(),
                                new Class<?>[] {ExecutorService.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("awaitTermination")) {
                                        entered.complete(null);
                                        release.get(WAIT_SECONDS, TimeUnit.SECONDS);
                                    }
                                    try {
                                        return method.invoke(executor, args);
                                    } catch (InvocationTargetException error) {
                                        throw error.getCause();
                                    }
                                });
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        new DefaultZLinkFrameworkOptions(),
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .channelInfrastructureExecutor(blockedExecutor))) {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            long base = System.nanoTime();
            long deadlineNanos = base + DEADLINE_NANOS;
            var fakeNow = new AtomicLong(base);
            runtime.terminationDeadline.set(
                    new ZLinkDrainDeadline(Instant.EPOCH, deadlineNanos, fakeNow::get));
            executor.execute(
                    () -> {
                        try {
                            release.get(WAIT_SECONDS, TimeUnit.SECONDS);
                        } catch (Exception ignored) {
                            Thread.currentThread().interrupt();
                        }
                    });
            runtime.forceStop(new IllegalStateException("pre-deadline failure"));
            try {
                entered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                fakeNow.set(deadlineNanos);
            } finally {
                release.complete(null);
            }
            var result = runtime.drained.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(
                    ZLinkFrameworkRuntime.InternalDrainForceReason.TEARDOWN_FAILED,
                    ((ZLinkFrameworkRuntime.InternalForceStopped) result).reason());
        }
    }

    @ParameterizedTest
    @EnumSource(Case.class)
    void completeForcedStopIgnoresExceptionTypeAndUsesCentralizedRule(Case scenario)
            throws Exception {
        var store = new ControlledStore();
        var options = new DefaultZLinkFrameworkOptions();
        configureQuietLease(options);
        options.addLocationStore(store);
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
        try {
            runtime.startupCompletion().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
            installFakeDeadline(runtime, scenario);
            var activeCall = scenario == Case.HANDED_OFF ? holdStoreCall(runtime, store) : null;
            try {
                if (scenario == Case.HANDED_OFF) {
                    runtime.registration.locations().expireStores();
                }
                Throwable failure =
                        scenario == Case.PRE_DEADLINE
                                ? new TimeoutException("unrelated inner timeout before deadline")
                                : new IllegalStateException("non-timeout failure after deadline");
                runtime.completeForcedStop(null, failure);
                var result = runtime.drained.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(
                        scenario.expected == ZLinkTerminationReason.DEADLINE_EXCEEDED
                                ? ZLinkFrameworkRuntime.InternalDrainForceReason.DEADLINE_EXCEEDED
                                : ZLinkFrameworkRuntime.InternalDrainForceReason.TEARDOWN_FAILED,
                        ((ZLinkFrameworkRuntime.InternalForceStopped) result).reason());
            } finally {
                releaseStoreCall(activeCall);
            }
        } finally {
            closeIgnoringExpectedFailure(runtime);
        }
    }

    @Test
    void directCloseAfterDeadlineReportsDeadlineExceededWithoutHandoffAndTeardownFailedWithHandoff()
            throws Exception {
        for (boolean handoff : new boolean[] {false, true}) {
            var store = new ControlledStore();
            var options = new DefaultZLinkFrameworkOptions();
            configureQuietLease(options);
            options.addLocationStore(store);
            try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                runtime.startupCompletion()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                var activeCall = handoff ? holdStoreCall(runtime, store) : null;
                try {
                    var closing = runtime.closeAsync(Duration.ZERO).toCompletableFuture();
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertFalse(failure.getCause() == null);
                    var terminal = runtime.status().terminationResult().orElseThrow();
                    assertEquals(
                            ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, terminal.outcome());
                    assertEquals(
                            handoff
                                    ? ZLinkFrameworkTerminationReason.TEARDOWN_FAILED
                                    : ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED,
                            terminal.reason());
                } finally {
                    releaseStoreCall(activeCall);
                }
            }
        }
    }

    private static void configureQuietLease(DefaultZLinkFrameworkOptions options) {
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofSeconds(30));
        options.configureLocations().setOwnerLeaseTtl(Duration.ofSeconds(60));
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
    }

    private static void closeIgnoringExpectedFailure(ZLinkFrameworkRuntime runtime) {
        try {
            runtime.close();
        } catch (ZLinkFrameworkShutdown.Failure ignored) {
            // Expected when a test injects a teardown failure or expires the Store lifetime.
        }
    }

    private static AtomicLong installFakeDeadline(ZLinkFrameworkRuntime runtime, Case scenario) {
        long base = System.nanoTime();
        long deadlineNanos = base + DEADLINE_NANOS;
        var fakeNow = new AtomicLong(scenario == Case.PRE_DEADLINE ? base : deadlineNanos);
        runtime.terminationDeadline.set(
                new ZLinkDrainDeadline(Instant.EPOCH, deadlineNanos, fakeNow::get));
        return fakeNow;
    }

    private static CompletableFuture<ZLinkStoreReadResult> holdStoreCall(
            ZLinkFrameworkRuntime runtime, ControlledStore store) {
        var held = new CompletableFuture<ZLinkStoreReadResult>();
        runtime.registration.locations().lifetime(store).submit(() -> false, c -> held);
        return held;
    }

    private static void releaseStoreCall(CompletableFuture<ZLinkStoreReadResult> held) {
        if (held != null) {
            held.complete(new ZLinkStoreReadMissing(Instant.now()));
        }
    }

    private static ExecutorService failChannelCleanup(ExecutorService executor) {
        var failure = new IllegalStateException("injected executor cleanup failure");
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

    private static ZLinkBackendAdapterProvider failingDrainStartProvider() {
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
                                        if (method.getName().equals("markServiceDraining")) {
                                            throw new IllegalStateException("drain start failed");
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

    private static final class ControlledStore implements ZLinkLocationStore {
        private final ZLinkInMemoryProviderLocationStore inner =
                new ZLinkInMemoryProviderLocationStore();
        final AtomicBoolean failDrainingWrite = new AtomicBoolean();
        final AtomicBoolean holdDrainingWrite = new AtomicBoolean();
        final CompletableFuture<Void> drainingWriteEntered = new CompletableFuture<>();
        final CompletableFuture<ZLinkStoreWriteResult> releaseDrainingWrite =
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
                                                    && isClientServerDescriptor(put.key()));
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
            return inner.scan(request, cancellation);
        }

        private static boolean isClientServerDescriptor(ZLinkStoreKey key) {
            return key != null && key.value().contains("marker-cs");
        }
    }
}
