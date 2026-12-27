package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityGenerationTransition;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkPostCommitRetryPolicyTest {
    private static final class StoreFailure extends RuntimeException
            implements ZLinkLocationStoreFailure {
        StoreFailure(String message) {
            super(message);
        }
    }

    private static final class ManualScheduler
            implements ZLinkCanonicalRelocationStateMachine.DelayScheduler {
        final Queue<Runnable> pending = new ArrayDeque<>();

        @Override
        public void schedule(Duration delay, Runnable work) {
            pending.add(work);
        }

        void runAll() {
            while (!pending.isEmpty()) {
                pending.remove().run();
            }
        }
    }

    private static final class RecordingHandler extends Handler {
        int warnings;

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                warnings++;
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    @Test
    void retriesStoreFailureAndConflictAndLogsWarningOnce() {
        var scheduler = new ManualScheduler();
        var attempts = new AtomicInteger();
        var logger = Logger.getLogger("test.postCommitRetry." + UUID.randomUUID());
        logger.setUseParentHandlers(false);
        logger.setLevel(Level.WARNING);
        var handler = new RecordingHandler();
        logger.addHandler(handler);
        try {
            CompletionStage<String> stage =
                    ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                            "activating phase",
                            cancellation -> {
                                int attempt = attempts.incrementAndGet();
                                if (attempt == 1) {
                                    return CompletableFuture.failedFuture(
                                            new StoreFailure("store unreachable"));
                                }
                                if (attempt == 2) {
                                    var snapshot =
                                            systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthoritySnapshotFixture
                                                    .authoritySnapshot(
                                                            "v1",
                                                            new byte[0],
                                                            1,
                                                            2,
                                                            "owner",
                                                            1,
                                                            new systems.zlink.framework.runtime
                                                                    .internal.locations
                                                                    .ZLinkPlacementAllocation(
                                                                    systems.zlink.framework.runtime
                                                                            .internal.locations
                                                                            .ZLinkPlacementAllocationState
                                                                            .ACTIVE,
                                                                    ZLinkPlacementObjectKind.ACTOR,
                                                                    "player",
                                                                    new ZLinkMeshNodeDescriptorKey(
                                                                            "mesh",
                                                                            RoutingId.from("node")),
                                                                    1,
                                                                    ZLinkPlacementCapacityBundle
                                                                            .actor(1)),
                                                            Optional.empty(),
                                                            java.time.Instant.now(),
                                                            null,
                                                            0);
                                    return CompletableFuture.failedFuture(
                                            new ZLinkAggregateRelocationCoordinator
                                                    .AuthorityConflictException(
                                                    new systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkAuthorityConflict(
                                                            snapshot)));
                                }
                                return CompletableFuture.completedFuture("ok");
                            },
                            () -> false,
                            scheduler,
                            null,
                            logger);
            scheduler.runAll();
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            assertEquals("ok", stage.toCompletableFuture().join());
            assertEquals(3, attempts.get());
            assertEquals(1, handler.warnings);
            assertTrue(scheduler.pending.isEmpty());
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    void stopsImmediatelyOnNonStoreFailuresWithoutScheduling() {
        var missing =
                new systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing(
                        java.time.Instant.now());
        var snapshot =
                systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture
                        .authoritySnapshot(
                                "v1",
                                new byte[0],
                                1,
                                2,
                                "owner",
                                1,
                                new systems.zlink.framework.runtime.internal.locations
                                        .ZLinkPlacementAllocation(
                                        systems.zlink.framework.runtime.internal.locations
                                                .ZLinkPlacementAllocationState.ACTIVE,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        "player",
                                        new ZLinkMeshNodeDescriptorKey(
                                                "mesh", RoutingId.from("node")),
                                        1,
                                        ZLinkPlacementCapacityBundle.actor(1)),
                                Optional.empty(),
                                java.time.Instant.now(),
                                null,
                                0);
        for (RuntimeException nonRetryable :
                List.of(
                        new IllegalStateException("Relocation phase authority differs"),
                        new IllegalStateException("Relocation was aborted"),
                        new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                                "corrupt"),
                        new ZLinkAggregateRelocationCoordinator.AuthorityConflictException(
                                new systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAuthorityGenerationExhausted()),
                        new ZLinkAggregateRelocationCoordinator.AuthorityConflictException(
                                new systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAuthorityConflict(missing)),
                        new ZLinkAggregateRelocationCoordinator.AuthorityConflictException(
                                new systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAuthorityConflict(
                                        snapshot,
                                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                                .UNAVAILABLE)),
                        new ZLinkAggregateRelocationCoordinator.AuthorityConflictException(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAggregateCommitResult.GENERATION_EXHAUSTED),
                        new ZLinkAggregateRelocationCoordinator.AuthorityConflictException(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAggregateCommitResult.STALE))) {
            var scheduler = new ManualScheduler();
            var attempts = new AtomicInteger();
            var logger = Logger.getLogger("test.postCommitNonRetry." + UUID.randomUUID());
            logger.setUseParentHandlers(false);
            var stage =
                    ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                    "normalization",
                                    cancellation -> {
                                        attempts.incrementAndGet();
                                        return CompletableFuture.failedFuture(nonRetryable);
                                    },
                                    () -> false,
                                    scheduler,
                                    null,
                                    logger)
                            .toCompletableFuture();
            assertTrue(stage.isCompletedExceptionally(), nonRetryable.getMessage());
            assertEquals(1, attempts.get(), nonRetryable.getMessage());
            assertTrue(scheduler.pending.isEmpty(), nonRetryable.getMessage());
        }
    }

    @Test
    void stopsWhenHostShutdownStartsAndLeavesNoScheduledWork() {
        var scheduler = new ManualScheduler();
        var shutdown = new AtomicBoolean();
        var attempts = new AtomicInteger();
        var logger = Logger.getLogger("test.postCommitShutdown." + UUID.randomUUID());
        logger.setUseParentHandlers(false);
        var stage =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "normalization",
                                cancellation -> {
                                    attempts.incrementAndGet();
                                    return CompletableFuture.failedFuture(
                                            new StoreFailure("store down"));
                                },
                                shutdown::get,
                                scheduler,
                                null,
                                logger)
                        .toCompletableFuture();
        assertEquals(1, attempts.get());
        assertEquals(1, scheduler.pending.size());

        shutdown.set(true);
        scheduler.runAll();

        assertTrue(stage.isCompletedExceptionally());
        assertEquals(1, attempts.get());
        assertTrue(scheduler.pending.isEmpty());
    }

    @Test
    void stopsWhenTargetLeaseEndsAndLeavesNoScheduledWork() {
        var scheduler = new ManualScheduler();
        var leaseValid = new AtomicBoolean(true);
        var attempts = new AtomicInteger();
        var logger = Logger.getLogger("test.postCommitLease." + UUID.randomUUID());
        logger.setUseParentHandlers(false);
        var stage =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "activating phase",
                                cancellation -> {
                                    attempts.incrementAndGet();
                                    return CompletableFuture.failedFuture(
                                            new StoreFailure("store down"));
                                },
                                () -> !leaseValid.get(),
                                scheduler,
                                null,
                                logger)
                        .toCompletableFuture();
        assertEquals(1, attempts.get());
        assertEquals(1, scheduler.pending.size());

        leaseValid.set(false);
        scheduler.runAll();

        assertTrue(stage.isCompletedExceptionally());
        assertEquals(1, attempts.get());
        assertTrue(scheduler.pending.isEmpty());
    }

    @Test
    void dispatchWaitsForFirstAttemptWithOrWithoutAcceptedRequests() {
        var order = new ArrayList<String>();
        var locations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    throw new AssertionError(method.getName());
                                });
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(
                        locations,
                        token -> true,
                        (key, snapshot) -> CompletableFuture.completedFuture(null));
        var stagingBackend =
                (ZLinkUserSpotAggregateStagingOwner.StagingBackend)
                        Proxy.newProxyInstance(
                                ZLinkUserSpotAggregateStagingOwner.StagingBackend.class
                                        .getClassLoader(),
                                new Class<?>[] {
                                    ZLinkUserSpotAggregateStagingOwner.StagingBackend.class
                                },
                                (proxy, method, args) -> {
                                    throw new AssertionError(method.getName());
                                });
        var normalized = new CompletableFuture<Void>();
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        RoutingId.from("target"),
                        1L,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(stagingBackend),
                        stableType -> null,
                        (lane, record) -> CompletableFuture.completedFuture(null),
                        null,
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> {
                            order.add("normalize");
                            return normalized;
                        });
        var owner = new ZLinkLocationOwnerToken("owner", 1L);
        var relocationId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relocationId);
        var actorKey = ZLinkAuthorityKeyCodec.actor("a");
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, "a", 1L, 1L, true, new byte[] {1}, List.of());
        var prepareRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1L,
                        1L,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        1L,
                                        1L,
                                        "v1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new byte[0],
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("target")),
                        1L,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        owner,
                        "v1");
        var prepared =
                new ZLinkAggregateRelocationCoordinator.Prepared(
                        fence, prepareRequest, new byte[32]);
        var acceptedRow =
                new ZLinkRelocationReplyRow(
                        relocationId,
                        actorKey,
                        new ZLinkRelocationReplyRow.Source(
                                "src", 1L, RoutingId.from("source").toHex(), 1L),
                        "00000000000000000000000000000001",
                        "1",
                        owner,
                        ZLinkRelocationReplyRow.State.ACCEPTED,
                        null);
        var stageRequest =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1L),
                        RoutingId.from("source"),
                        1L,
                        "src",
                        1L,
                        RoutingId.from("target"),
                        1L,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        "mesh",
                        "spot-1",
                        "room",
                        false,
                        false,
                        ZLinkRelocationStreamFixture.receive(root),
                        List.of(
                                new ZLinkSpotRetireControl.ParticipantFence(
                                        actorKey,
                                        ZLinkPlacementObjectKind.ACTOR.value(),
                                        "a",
                                        "player",
                                        true,
                                        1L,
                                        1L)),
                        List.of());
        var withAccepted =
                new ZLinkTargetRelocationReplies(
                        stageRequest, coordinator, locations, Runnable::run, List.of(acceptedRow));
        var joined =
                endpoint.openAndNormalize(
                                prepared,
                                withAccepted,
                                () -> {
                                    order.add("open");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .thenRun(() -> order.add("joined"))
                        .toCompletableFuture();
        assertFalse(joined.isDone());
        assertEquals(List.of("normalize"), order);
        prepared.firstMarker().complete(null);
        assertEquals(List.of("normalize", "open"), order);
        assertFalse(joined.isDone());
        normalized.complete(null);
        joined.join();
        assertEquals(List.of("normalize", "open", "joined"), order);

        order.clear();
        var withoutAccepted =
                new ZLinkTargetRelocationReplies(
                        stageRequest, coordinator, locations, Runnable::run, List.of());
        endpoint.openAndNormalize(
                        prepared,
                        withoutAccepted,
                        () -> {
                            order.add("open");
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();
        assertEquals(List.of("normalize", "open"), order);
    }

    @Test
    void drainingAloneDoesNotStopPostCommitRetryAndStopsOnClosingDeadlineOrLeaseExpiry() {
        var leaseValid = new AtomicBoolean(true);
        var deadlineReached = new AtomicBoolean(false);
        var closing = new AtomicBoolean(false);
        var owner = new ZLinkLocationOwnerToken("owner", 1L);
        var locations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    throw new AssertionError(method.getName());
                                });
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(
                        locations,
                        token -> leaseValid.get(),
                        (key, snapshot) -> CompletableFuture.completedFuture(null));

        assertFalse(
                ZLinkCanonicalRelocationStateMachine.isPostCommitRetryStopped(
                        deadlineReached::get, closing::get, coordinator, owner));

        deadlineReached.set(true);
        assertTrue(
                ZLinkCanonicalRelocationStateMachine.isPostCommitRetryStopped(
                        deadlineReached::get, closing::get, coordinator, owner));

        deadlineReached.set(false);
        closing.set(true);
        assertTrue(
                ZLinkCanonicalRelocationStateMachine.isPostCommitRetryStopped(
                        deadlineReached::get, closing::get, coordinator, owner));

        closing.set(false);
        leaseValid.set(false);
        assertTrue(
                ZLinkCanonicalRelocationStateMachine.isPostCommitRetryStopped(
                        deadlineReached::get, closing::get, coordinator, owner));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void drainBeforeOrDuringFirstCleanupOpensUserSpotDispatch(boolean alreadyDraining)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var objects = options.addRouteMesh("mesh").listen("tcp://127.0.0.1:0").objects().server();
        objects.addEntrySpot(ZLinkLocalSpotMessageFollowTest.Lobby.class);
        objects.addActorFactory(
                "player",
                ZLinkLocalSpotMessageFollowTest.Player.class,
                ZLinkLocalSpotMessageFollowTest.PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        try (var host =
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                        ZLinkFrameworkRuntimeTestAccess.start(
                                options, new ZLinkJavaBackendAdapterFactory()))) {
            var runtime = ZLinkFrameworkRuntimeTestAccess.spots(host);
            var owner = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host).currentOwnerToken();
            var entered = new CompletableFuture<Void>();
            var reply = new CompletableFuture<Void>();
            var attempts = new AtomicInteger();
            var locations =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) -> {
                                        throw new AssertionError(method.getName());
                                    });
            var coordinator =
                    new ZLinkAggregateRelocationCoordinator(
                            locations,
                            token -> true,
                            (key, snapshot) -> CompletableFuture.completedFuture(null));
            var stagingBackend =
                    (ZLinkUserSpotAggregateStagingOwner.StagingBackend)
                            Proxy.newProxyInstance(
                                    ZLinkUserSpotAggregateStagingOwner.StagingBackend.class
                                            .getClassLoader(),
                                    new Class<?>[] {
                                        ZLinkUserSpotAggregateStagingOwner.StagingBackend.class
                                    },
                                    (proxy, method, args) -> {
                                        throw new AssertionError(method.getName());
                                    });
            var endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            RoutingId.from("target"),
                            1L,
                            coordinator,
                            new ZLinkUserSpotAggregateStagingOwner(stagingBackend),
                            stableType -> null,
                            (lane, record) -> CompletableFuture.completedFuture(null),
                            null,
                            Duration.ofSeconds(1),
                            (ignored, cancellation) ->
                                    runtime.cleanCommitted(
                                            owner,
                                            signal -> {
                                                attempts.incrementAndGet();
                                                entered.complete(null);
                                                return reply;
                                            }),
                            runtime,
                            null,
                            locations,
                            null);
            var relocationId = UUID.randomUUID();
            var root =
                    ZLinkCanonicalActorRelocationEnvelope.encode(
                            relocationId, "a", 1L, 1L, true, new byte[] {1}, List.of());
            var prepareRequest =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            relocationId,
                            1L,
                            1L,
                            List.of(
                                    new ZLinkAggregateRelocationCoordinator.Participant(
                                            ZLinkAuthorityKeyCodec.actor("a"),
                                            ZLinkPlacementObjectKind.ACTOR,
                                            1L,
                                            1L,
                                            "v1",
                                            ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                            new byte[0],
                                            new byte[] {'[', ']'})),
                            ZLinkRelocationStreamFixture.receive(root),
                            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("target")),
                            1L,
                            new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                            owner,
                            "v1");
            var prepared =
                    new ZLinkAggregateRelocationCoordinator.Prepared(
                            ZLinkAggregateFence.markerlessRelocation(relocationId),
                            prepareRequest,
                            new byte[32]);

            if (alreadyDraining) {
                runtime.beginDrain().toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
            var opens = new AtomicInteger();
            var published =
                    endpoint.openAndNormalize(
                                    prepared,
                                    null,
                                    () -> {
                                        opens.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            try {
                entered.get(5, TimeUnit.SECONDS);
                assertEquals(0, opens.get());
                if (!alreadyDraining) {
                    runtime.beginDrain().toCompletableFuture().get(5, TimeUnit.SECONDS);
                }
                published.get(5, TimeUnit.SECONDS);
                assertEquals(1, opens.get());
                assertEquals(1, attempts.get());
            } finally {
                reply.complete(null);
            }
        }
    }

    @Test
    void retryAfterCommitStopsWhenClosingDuringRetryWithoutRecursion() throws Exception {
        var logger = Logger.getLogger("test.postCommitClose." + UUID.randomUUID());
        logger.setUseParentHandlers(false);
        var attempts = new AtomicInteger();
        var closing = new AtomicBoolean();
        var pending = new AtomicReference<Runnable>();

        var retryFuture =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "normalization",
                                cancellation -> {
                                    attempts.incrementAndGet();
                                    return CompletableFuture.failedFuture(
                                            new StoreFailure("store down"));
                                },
                                closing::get,
                                (delay, work) -> pending.set(work),
                                null,
                                logger)
                        .toCompletableFuture();

        assertFalse(retryFuture.isDone());
        assertEquals(1, attempts.get());
        assertNotNull(pending.get());

        closing.set(true);
        pending.getAndSet(null).run();
        var failure =
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> retryFuture.get(5, TimeUnit.SECONDS));
        assertInstanceOf(StoreFailure.class, failure.getCause());
        assertEquals(1, attempts.get());

        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var objects = options.addRouteMesh("mesh").listen("tcp://127.0.0.1:0").objects().server();
        objects.addEntrySpot(ZLinkLocalSpotMessageFollowTest.Lobby.class);
        objects.addActorFactory(
                "player",
                ZLinkLocalSpotMessageFollowTest.Player.class,
                ZLinkLocalSpotMessageFollowTest.PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        var ranAfterClose = new CompletableFuture<Void>();
        try (var host =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            var runtime = ZLinkFrameworkRuntimeTestAccess.spots(host);
            runtime.beginClose();
            ZLinkCanonicalRelocationStateMachine.scheduleAfter(
                    Duration.ofMillis(1), () -> ranAfterClose.complete(null));
        }
        ranAfterClose.get(5, TimeUnit.SECONDS);
    }

    @Test
    void retryAfterCommitSkipsStoppedInitialAttemptCancelsInFlightAndIgnoresLateSuccess() {
        var logger = Logger.getLogger("test.postCommitInFlight." + UUID.randomUUID());
        logger.setUseParentHandlers(false);
        var scheduler = new ManualScheduler();

        // Already stopped before first attempt: operation must not be invoked.
        var initialAttempts = new AtomicInteger();
        var alreadyStopped =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "authority read",
                                cancellation -> {
                                    initialAttempts.incrementAndGet();
                                    return CompletableFuture.completedFuture("unexpected");
                                },
                                () -> true,
                                scheduler,
                                null,
                                logger)
                        .toCompletableFuture();
        assertTrue(alreadyStopped.isCompletedExceptionally());
        assertEquals(0, initialAttempts.get());

        // In-flight Store call receives the combined stop signal; a late success must not escape.
        var stopped = new AtomicBoolean();
        var inFlight = new CompletableFuture<String>();
        var observedCancellation = new AtomicReference<ZLinkStoreCancellation>();
        var nextStepStarted = new AtomicBoolean();
        var stage =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "authority read",
                                cancellation -> {
                                    observedCancellation.set(cancellation);
                                    return inFlight;
                                },
                                stopped::get,
                                scheduler,
                                null,
                                logger)
                        .thenRun(() -> nextStepStarted.set(true))
                        .toCompletableFuture();
        assertNotNull(observedCancellation.get());
        assertFalse(observedCancellation.get().isCancellationRequested());

        stopped.set(true);
        assertTrue(observedCancellation.get().isCancellationRequested());

        inFlight.complete("late-success");
        assertTrue(stage.isCompletedExceptionally());
        assertFalse(nextStepStarted.get());
        assertTrue(scheduler.pending.isEmpty());
    }

    @Test
    void normalizeConflictRetriesOnSnapshotAndStopsOnMissing() {
        var actorKey = ZLinkAuthorityKeyCodec.actor("norm-actor");
        var relocationId = UUID.randomUUID();
        var targetOwner = new ZLinkLocationOwnerToken("target-owner", 2L);
        var targetRid = RoutingId.from("target-node");
        var sourceRid = RoutingId.from("source-node");
        var appPayload =
                new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                systems.zlink.framework.runtime.locations
                                        .ZLinkActorAuthorityPayloadCodec.State.READY,
                                "player",
                                "norm-actor",
                                "spot-1",
                                1L,
                                1,
                                targetOwner.ownerId(),
                                targetOwner.leaseGeneration(),
                                "mesh",
                                targetRid,
                                3L);
        var allocation =
                new systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation(
                        systems.zlink.framework.runtime.internal.locations
                                .ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.ACTOR,
                        "player",
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        3L,
                        ZLinkPlacementCapacityBundle.actor(1));
        var jsonFactory = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
        var sourceNode =
                jsonFactory
                        .objectNode()
                        .put("nodeRid", sourceRid.toHex())
                        .put("nodeGeneration", "1")
                        .put("ownerId", "source-owner")
                        .put("ownerLeaseGeneration", "1");
        var targetNode =
                jsonFactory
                        .objectNode()
                        .put("nodeRid", targetRid.toHex())
                        .put("nodeGeneration", "3")
                        .put("ownerId", targetOwner.ownerId())
                        .put(
                                "ownerLeaseGeneration",
                                Long.toUnsignedString(targetOwner.leaseGeneration()))
                        .put("attemptGeneration", "1");
        var coordinatorNode =
                jsonFactory
                        .objectNode()
                        .put("nodeRid", sourceRid.toHex())
                        .put("nodeGeneration", "1")
                        .put("ownerId", "source-owner")
                        .put("ownerLeaseGeneration", "1")
                        .put("expectedStoreVersion", "v0");
        var relocationNode =
                jsonFactory
                        .objectNode()
                        .put("relocationId", relocationId.toString())
                        .put("phase", "completed")
                        .put("sourceInventorySha256", "00".repeat(32))
                        .put("applicationVersion", "1");
        relocationNode.set("source", sourceNode);
        relocationNode.set("target", targetNode);
        relocationNode.set("coordinator", coordinatorNode);
        var relocation =
                new systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityRelocation(
                        relocationNode);
        var completedV1 =
                systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture
                        .authoritySnapshot(
                                "v1",
                                appPayload,
                                1L,
                                2L,
                                targetOwner.ownerId(),
                                targetOwner.leaseGeneration(),
                                allocation,
                                Optional.empty(),
                                java.time.Instant.now(),
                                relocation,
                                0L);
        var completedV2 =
                systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture
                        .authoritySnapshot(
                                "v2",
                                appPayload,
                                1L,
                                2L,
                                targetOwner.ownerId(),
                                targetOwner.leaseGeneration(),
                                allocation,
                                Optional.empty(),
                                java.time.Instant.now(),
                                relocation,
                                0L);
        var steadyV3 =
                systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture
                        .authoritySnapshot(
                                "v3",
                                appPayload,
                                1L,
                                2L,
                                targetOwner.ownerId(),
                                targetOwner.leaseGeneration(),
                                allocation,
                                Optional.empty(),
                                java.time.Instant.now(),
                                null,
                                0L);
        var current = new AtomicReference<>(completedV1);
        var conflicts = new AtomicInteger();
        var repo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("normalizeCommittedMarker")) {
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getName().equals("read")) {
                                        return CompletableFuture.completedFuture(current.get());
                                    }
                                    if (method.getName().equals("readAggregateProgress")) {
                                        return CompletableFuture.completedFuture(Optional.empty());
                                    }
                                    if (method.getName().equals("compareExchange")) {
                                        if (conflicts.incrementAndGet() == 1) {
                                            current.set(completedV2);
                                            return CompletableFuture.completedFuture(
                                                    new systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkAuthorityConflict(
                                                            completedV2));
                                        }
                                        current.set(steadyV3);
                                        return CompletableFuture.completedFuture(
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkAuthorityStored(
                                                        "v3",
                                                        appPayload,
                                                        1L,
                                                        2L,
                                                        targetOwner.ownerId(),
                                                        targetOwner.leaseGeneration(),
                                                        allocation,
                                                        java.time.Instant.now()));
                                    }
                                    throw new AssertionError(method.getName());
                                });
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, ignored -> true);
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, "norm-actor", 1L, 1L, true, new byte[] {1}, List.of());
        var prepareRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1L,
                        1L,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        1L,
                                        1L,
                                        "v0",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        appPayload,
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        3L,
                        ZLinkPlacementCapacityBundle.actor(1),
                        targetOwner,
                        "v0");
        var prepared =
                new ZLinkAggregateRelocationCoordinator.Prepared(
                        ZLinkAggregateFence.markerlessRelocation(relocationId),
                        prepareRequest,
                        new byte[32]);
        var scheduler = new ManualScheduler();
        var attempts = new AtomicInteger();
        var logger = Logger.getLogger("test.normConflict." + UUID.randomUUID());
        logger.setUseParentHandlers(false);
        var retried =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "normalization",
                                cancellation -> {
                                    attempts.incrementAndGet();
                                    return coordinator.normalizePublished(prepared, cancellation);
                                },
                                () -> false,
                                scheduler,
                                null,
                                logger)
                        .toCompletableFuture();
        scheduler.runAll();
        assertNull(retried.join());
        assertEquals(2, attempts.get());
        assertEquals(2, conflicts.get());
        assertNull(current.get().relocation());

        // The participant disappeared before the CAS. Its cleanup is complete.
        current.set(completedV1);
        var missingAttempts = new AtomicInteger();
        var missingScheduler = new ManualScheduler();
        var missingRepo =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("normalizeCommittedMarker")) {
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getName().equals("read")) {
                                        return CompletableFuture.completedFuture(completedV1);
                                    }
                                    if (method.getName().equals("readAggregateProgress")) {
                                        return CompletableFuture.completedFuture(Optional.empty());
                                    }
                                    if (method.getName().equals("compareExchange")) {
                                        return CompletableFuture.completedFuture(
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkAuthorityConflict(
                                                        new systems.zlink.framework.runtime.internal
                                                                .locations.ZLinkAuthorityMissing(
                                                                java.time.Instant.now())));
                                    }
                                    throw new AssertionError(method.getName());
                                });
        var missingCoordinator =
                new ZLinkAggregateRelocationCoordinator(missingRepo, ignored -> true);
        var missingStage =
                ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                                "normalization",
                                cancellation -> {
                                    missingAttempts.incrementAndGet();
                                    return missingCoordinator.normalizePublished(
                                            prepared, cancellation);
                                },
                                () -> false,
                                missingScheduler,
                                null,
                                logger)
                        .toCompletableFuture();
        assertNull(missingStage.join());
        assertEquals(1, missingAttempts.get());
        assertTrue(missingScheduler.pending.isEmpty());
    }
}
