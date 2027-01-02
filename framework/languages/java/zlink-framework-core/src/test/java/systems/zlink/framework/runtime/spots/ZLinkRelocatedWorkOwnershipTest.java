package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkRelocatedWorkFixture.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.configuration.ZLinkUserSpotFactoryBuilder;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.errors.ZLinkOperationCanceledException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Relocation §4.4, §10: every accepted message and timer tick runs once, on the node that owns the
 * object, and no node runs it while the owner is unknown.
 */
final class ZLinkRelocatedWorkOwnershipTest {
    private static final String MESH = "relocated-work";
    private static final String OBJECT = "moving-object";
    private static final String SOURCE = "work-source";
    private static final String TARGET = "work-target";

    enum Moved {
        ACTOR,
        USER_SPOT,
        INSTANCE_SPOT
    }

    enum InitializationFailure {
        SYNCHRONOUS,
        ASYNCHRONOUS,
        CANCELLED,
        CANCELLED_STAGE,
        PENDING
    }

    enum Authority {
        TARGET_COMMITTED,
        SOURCE_PRESERVED,
        /** The source cannot read the Store after its Preserve fence won. */
        SOURCE_PRESERVED_THEN_UNREADABLE,
        UNREADABLE;

        boolean keepsSource() {
            return this == SOURCE_PRESERVED || this == SOURCE_PRESERVED_THEN_UNREADABLE;
        }
    }

    enum ClosingSpot {
        SPOT_WIDE,
        PER_ACTOR,
        INSTANCE
    }

    enum SealEnd {
        QUEUE_RESTORED,
        QUEUE_COMMITTED,
        AUTHORITY_UNDECIDED
    }

    private static final List<String> ORDER = new java.util.concurrent.CopyOnWriteArrayList<>();
    private static final Map<String, List<String>> RUNS = new ConcurrentHashMap<>();
    private static final Map<String, CompletableFuture<Void>> SIGNALS = new ConcurrentHashMap<>();
    private static volatile CompletableFuture<Void> captured;
    private static volatile CompletableFuture<Void> releaseCapture;
    private static volatile CompletionStage<Boolean> requestedClose;
    private static volatile CompletionStage<String> closeReply;
    private static final AtomicReference<String> capturedActorId = new AtomicReference<>();
    private static final AtomicInteger heldMemberRequestCount = new AtomicInteger();
    private static volatile Supplier<CompletionStage<Void>> restoreState;
    private static volatile boolean rejectRoomConfiguration;
    private static volatile InitializationFailure initializationFailure;
    private static volatile CompletableFuture<Void> initializationEntered;
    private static volatile CompletableFuture<Void> initializationGate;
    private static volatile CompletableFuture<Void> handlerEntered;
    private static volatile CompletableFuture<Void> handlerFailureGate;
    private static volatile boolean failRelocatedHandler;
    private static volatile CompletableFuture<Void> stateRestored;
    private static final AtomicInteger stateRestorations = new AtomicInteger();
    private static final AtomicInteger targetInitializations = new AtomicInteger();

    @BeforeEach
    void reset() {
        RUNS.clear();
        ORDER.clear();
        rejectRoomConfiguration = false;
        initializationFailure = null;
        initializationEntered = new CompletableFuture<>();
        initializationGate = new CompletableFuture<>();
        handlerEntered = new CompletableFuture<>();
        handlerFailureGate = new CompletableFuture<>();
        failRelocatedHandler = false;
        stateRestored = new CompletableFuture<>();
        stateRestorations.set(0);
        targetInitializations.set(0);
        SIGNALS.clear();
        captured = new CompletableFuture<>();
        releaseCapture = new CompletableFuture<>();
        requestedClose = null;
        capturedActorId.set(null);
        heldMemberRequestCount.set(0);
        restoreState = () -> CompletableFuture.completedFuture(null);
    }

    static Stream<Arguments> units() {
        return Arrays.stream(Moved.values())
                .flatMap(
                        moved ->
                                Arrays.stream(Authority.values())
                                        .map(authority -> Arguments.of(moved, authority)));
    }

    @ParameterizedTest
    @MethodSource("units")
    @Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void acceptedWorkRunsOnceOnItsOwner(Moved moved, Authority authority) throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var sourceStore = new SourceStore(locations, OBJECT);
        var sourceDrains = new ZLinkMeshDrainCoordinator(List.of(MESH));
        var sourceTimers = new HeldTimers();
        var targetCommit = new TargetCommit(sourceStore::holdReads);
        try (var source =
                start(
                        options(
                                SOURCE,
                                sourceStore,
                                null,
                                ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .meshDrains(() -> sourceDrains)
                                .spotTimerExecutor(sourceTimers.executor()))) {
            serve(source);
            create(source, moved);
            var ready = observeSourceReady(sourceStore, moved);
            assertEquals(SOURCE, await(request(source, moved, "start")));
            await(ready);
            awaitRun(SOURCE, "tick");
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                    start(
                            options(
                                    TARGET,
                                    locations,
                                    endpoint,
                                    ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .aggregateRelocationAuthorityStoreDecorator(
                                            targetCommit::hold))) {
                try {
                    serve(target);
                    ZLinkStatusAwait.matching(
                                    source.routeMeshRuntime().observe(MESH, 8),
                                    status -> status.isReady() && status.readyPeerCount() > 0)
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var lane = lane(source, moved);
                    sourceTimers.hold();
                    await(request(source, moved, "before the seal"));
                    var relocation =
                            source.relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(1)));
                    await(captured);
                    var held = request(source, moved, "held");
                    await(held.admitted());
                    sourceTimers.release();
                    releaseCapture.complete(null);
                    await(targetCommit.reached);

                    switch (authority) {
                        case TARGET_COMMITTED -> {
                            targetCommit.release.complete(null);
                            awaitRun(TARGET, "held");
                            awaitRun(TARGET, "tick");
                            if (moved != Moved.ACTOR) await(targetCommit.progressRemoved);
                            sourceStore.answerReads();
                            await(settlements(source).closeSourceSettlements());
                        }
                        case SOURCE_PRESERVED, SOURCE_PRESERVED_THEN_UNREADABLE -> {
                            if (authority == Authority.SOURCE_PRESERVED_THEN_UNREADABLE)
                                sourceStore.failReadsAfterTheNextWrite();
                            sourceDrains.sealAll();
                            sourceStore.releaseReads();
                        }
                        case UNREADABLE -> {
                            sourceStore.failReads();
                            await(settlements(source).closeSourceSettlements());
                        }
                    }
                    relocation
                            .handle((result, failure) -> null)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    if (authority.keepsSource()) {
                        var resumed = nextTick(SOURCE);
                        awaitRun(SOURCE, "held");
                        assertDoesNotThrow(
                                () -> await(resumed), "the owner keeps its timers running");
                    } else if (lane.steady()) {
                        // An open lane finishes before the runs are counted.
                        await(lane.awaitQuiescence());
                    }
                    targetCommit.release.complete(null);
                    await(targetCommit.settled);
                    if (!authority.keepsSource()) {
                        awaitRun(TARGET, "held");
                        assertDoesNotThrow(
                                () -> await(lane.awaitQuiescence()),
                                "a source that lost its object keeps no accepted work");
                        assertEquals(
                                0,
                                source.status()
                                        .capacity()
                                        .applicationJobQueue()
                                        .queuedApplicationJobs(),
                                "a source that lost its object keeps no permit");
                    }

                    String owner = authority.keepsSource() ? SOURCE : TARGET;
                    assertEquals(
                            List.of(owner),
                            nodesThatRan("held"),
                            "each message runs once on its owner");
                    RUNS.forEach(
                            (item, nodes) ->
                                    assertEquals(
                                            1,
                                            nodes.size(),
                                            item + " runs once, but ran on " + nodes));
                    assertEquals(
                            authority.keepsSource(),
                            lane.steady(),
                            "only the owner keeps an open queue");
                } finally {
                    targetCommit.release.complete(null);
                    sourceStore.releaseReads();
                }
            }
        }
    }

    static Stream<Arguments> initializationFailures() {
        return Stream.of(
                Arguments.of(Moved.USER_SPOT, InitializationFailure.SYNCHRONOUS),
                Arguments.of(Moved.USER_SPOT, InitializationFailure.ASYNCHRONOUS),
                Arguments.of(Moved.USER_SPOT, InitializationFailure.CANCELLED),
                Arguments.of(Moved.USER_SPOT, InitializationFailure.CANCELLED_STAGE),
                Arguments.of(Moved.INSTANCE_SPOT, InitializationFailure.SYNCHRONOUS),
                Arguments.of(Moved.INSTANCE_SPOT, InitializationFailure.ASYNCHRONOUS),
                Arguments.of(Moved.INSTANCE_SPOT, InitializationFailure.CANCELLED),
                Arguments.of(Moved.INSTANCE_SPOT, InitializationFailure.CANCELLED_STAGE));
    }

    @ParameterizedTest
    @MethodSource("initializationFailures")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void relocatedInitializationFailureKeepsTheCommittedTargetReady(
            Moved moved, InitializationFailure failure) throws Exception {
        initializationFailure = failure;
        restoreState =
                () -> {
                    stateRestorations.incrementAndGet();
                    stateRestored.complete(null);
                    return CompletableFuture.completedFuture(null);
                };
        var locations = new ZLinkInMemoryLocationRepository();
        var sourceStore = new SourceStore(locations, OBJECT);
        var targetCommit = new TargetCommit(() -> {});
        try (var source =
                        start(
                                options(
                                        SOURCE,
                                        sourceStore,
                                        null,
                                        ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                                new ZLinkFrameworkRuntimeTestAccess.Construction());
                var target =
                        start(
                                options(
                                        TARGET,
                                        locations,
                                        source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                                .endpoint(),
                                        ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .aggregateRelocationAuthorityStoreDecorator(
                                                targetCommit::hold))) {
            serve(source);
            serve(target);
            create(source, moved);
            assertEquals(SOURCE, await(request(source, moved, "start")));
            ZLinkStatusAwait.matching(
                            source.routeMeshRuntime().observe(MESH, 8),
                            status -> status.isReady() && status.readyPeerCount() > 0)
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var relocation =
                    source.relocate(
                            new ZLinkFrameworkRelocationOptions(
                                    ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                    null,
                                    Duration.ofMinutes(1)));
            await(captured);
            var accepted = request(source, moved, "held");
            await(accepted.admitted());
            releaseCapture.complete(null);
            await(stateRestored);
            await(targetCommit.reached);
            var targetErrors =
                    ZLinkSpotRuntimeTestAccess.dispatchErrors(
                            ZLinkFrameworkRuntimeTestAccess.spots(target));
            long errorsBeforeInitialize = targetErrors.reportedCount();
            targetCommit.release.complete(null);
            awaitInitializationWait();

            if (failure == InitializationFailure.ASYNCHRONOUS) {
                assertFalse(accepted.toCompletableFuture().isDone());
                initializationGate.completeExceptionally(
                        new IllegalStateException("asynchronous initialize failure"));
            }
            assertEquals(TARGET + ":41", await(accepted));
            await(relocation);
            await(targetCommit.progressRemoved);
            assertEquals(TARGET + ":42", await(request(target, moved, "after")));
            assertEquals(List.of("held", "after"), ORDER);
            assertEquals(List.of(TARGET), nodesThatRan("after"));
            awaitRun(TARGET, "tick");
            assertEquals(1, targetInitializations.get());
            assertEquals(1, stateRestorations.get());
            assertEquals(List.of(TARGET), nodesThatRan("held"));
            assertEquals(errorsBeforeInitialize + 1, targetErrors.reportedCount());
        } finally {
            targetCommit.release.complete(null);
            releaseCapture.complete(null);
        }
    }

    static Stream<Moved> spotKinds() {
        return Stream.of(Moved.USER_SPOT, Moved.INSTANCE_SPOT);
    }

    enum ShutdownCase {
        BEFORE_COMMIT,
        SUCCESS,
        APPLICATION_FAILURE,
        HANDLER_FAILURE,
        DEADLINE
    }

    static Stream<Arguments> shutdownCases() {
        return spotKinds()
                .flatMap(
                        moved ->
                                Stream.of(ShutdownCase.values())
                                        .map(scenario -> Arguments.of(moved, scenario)));
    }

    static Stream<Moved> relocatedHandlerFailureCases() {
        return spotKinds();
    }

    private static void assertShutdownDiagnostics(
            DispatchErrorSink sink,
            int eventIndex,
            long traceCountBefore,
            systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter reporter,
            int expectedRequestErrors,
            int expectedInitializationErrors)
            throws Exception {
        long expectedErrors = expectedRequestErrors + expectedInitializationErrors;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (reporter.flow().tracedCount() - traceCountBefore < expectedErrors
                && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        assertTrue(reporter.flow().tracedCount() - traceCountBefore >= expectedErrors);
        sink.awaitDispatchErrorsSince(eventIndex, expectedErrors);
        ZLinkTelemetryTestFence.awaitIdle();

        var events = sink.dispatchErrorsSince(eventIndex);
        var requestErrors =
                events.stream()
                        .filter(
                                event ->
                                        event.surface().equals("spot")
                                                && event.kind().equals("request")
                                                && event.action().equals("reply_error"))
                        .toList();
        String initError = "initialization failed during shutdown";
        var initializationErrors =
                events.stream()
                        .filter(
                                event ->
                                        event.surface().equals("spot")
                                                && event.kind().equals("control")
                                                && event.action().equals("fail_caller")
                                                && event.sourceRid().isEmpty()
                                                && event.errorMessage().equals(initError))
                        .toList();
        assertEquals(
                expectedRequestErrors,
                requestErrors.size(),
                "held request failures are SPOT / REQUEST / REPLY_ERROR diagnostics");
        assertTrue(
                requestErrors.stream()
                        .allMatch(
                                event ->
                                        !event.sourceRid().isEmpty()
                                                && event.phase().isEmpty()
                                                && !event.errorMessage().contains(initError)),
                "request errors must not contain the initialization lifecycle failure");
        assertEquals(
                expectedInitializationErrors,
                initializationErrors.size(),
                "the application initialization failure is a separate SPOT / CONTROL / "
                        + "FAIL_CALLER diagnostic");
        assertTrue(
                initializationErrors.stream().allMatch(event -> event.phase().isEmpty()),
                "initialization lifecycle failures have no message-flow phase");
        assertEquals(
                0,
                events.stream()
                        .filter(
                                event ->
                                        event.surface().equals("actor_relocation")
                                                && event.packet().startsWith("target_prepare_"))
                        .count(),
                "target preparation does not emit ACTOR_RELOCATION diagnostics");
        assertEquals(expectedErrors, events.size());
    }

    private record DispatchErrorEvent(
            String phase,
            String surface,
            String kind,
            String packet,
            String sourceRid,
            String action,
            String errorMessage) {}

    private static final class DispatchErrorSink extends Handler implements AutoCloseable {
        private final Logger logger =
                Logger.getLogger(
                        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                .getName());
        private final List<String> records = Collections.synchronizedList(new ArrayList<>());
        private final java.util.logging.Level previousLevel = logger.getLevel();
        private final boolean previousParentHandlers = logger.getUseParentHandlers();

        DispatchErrorSink() {
            logger.setUseParentHandlers(false);
            logger.setLevel(java.util.logging.Level.ALL);
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record.getMessage());
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
            logger.setLevel(previousLevel);
            logger.setUseParentHandlers(previousParentHandlers);
        }

        int size() {
            return records.size();
        }

        List<DispatchErrorEvent> dispatchErrorsSince(int start) {
            synchronized (records) {
                return records.subList(start, records.size()).stream()
                        .filter(
                                message ->
                                        message.startsWith(
                                                "zlink flow: event_id=zlink.dispatch_error"))
                        .map(DispatchErrorSink::parse)
                        .toList();
            }
        }

        void awaitDispatchErrorsSince(int start, long expectedCount) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (dispatchErrorsSince(start).size() < expectedCount
                    && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            assertTrue(
                    dispatchErrorsSince(start).size() >= expectedCount,
                    "expected dispatch diagnostics were not recorded by the error sink");
        }

        private static DispatchErrorEvent parse(String line) {
            var fields = new java.util.HashMap<String, String>();
            String[] parts = line.split(" ");
            for (int index = 0; index < parts.length; index++) {
                String part = parts[index];
                int equals = part.indexOf('=');
                if (equals > 0) {
                    String key = part.substring(0, equals);
                    String value = part.substring(equals + 1);
                    if (key.equals("error_message")) {
                        value =
                                String.join(" ", Arrays.copyOfRange(parts, index, parts.length))
                                        .substring("error_message=".length());
                    }
                    fields.put(key, value);
                }
            }
            return new DispatchErrorEvent(
                    fields.getOrDefault("phase", ""),
                    fields.getOrDefault("surface", ""),
                    fields.getOrDefault("kind", ""),
                    fields.getOrDefault("packet", ""),
                    fields.getOrDefault("source_rid", ""),
                    fields.getOrDefault("action", ""),
                    fields.getOrDefault("error_message", ""));
        }
    }

    @ParameterizedTest
    @MethodSource("shutdownCases")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void targetShutdownWaitsForVerifiedRelocationUntilDeadline(Moved moved, ShutdownCase scenario)
            throws Exception {
        assertTargetShutdownWaitsForVerifiedRelocationUntilDeadline(moved, scenario);
    }

    @ParameterizedTest
    @MethodSource("relocatedHandlerFailureCases")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void relocatedRequestHandlerFailureReportsExactlyOnce(Moved moved) throws Exception {
        assertTargetShutdownWaitsForVerifiedRelocationUntilDeadline(
                moved, ShutdownCase.HANDLER_FAILURE);
    }

    private void assertTargetShutdownWaitsForVerifiedRelocationUntilDeadline(
            Moved moved, ShutdownCase scenario) throws Exception {
        initializationFailure = InitializationFailure.PENDING;
        failRelocatedHandler = scenario == ShutdownCase.HANDLER_FAILURE;
        restoreState = () -> CompletableFuture.completedFuture(null);
        var locations = new ZLinkInMemoryLocationRepository();
        var sourceStore = new SourceStore(locations, OBJECT);
        var targetCommit = new TargetCommit(() -> {});
        targetCommit.representativeKey = ZLinkAuthorityKeyCodec.spot(OBJECT);
        try (var errorSink = new DispatchErrorSink();
                var source =
                        start(
                                options(
                                        SOURCE,
                                        sourceStore,
                                        null,
                                        ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                                new ZLinkFrameworkRuntimeTestAccess.Construction());
                var target =
                        start(
                                options(
                                        TARGET,
                                        locations,
                                        source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                                .endpoint(),
                                        ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .aggregateRelocationAuthorityStoreDecorator(
                                                targetCommit::hold))) {
            serve(source);
            serve(target);
            create(source, moved);
            assertEquals(SOURCE, await(request(source, moved, "start")));
            ZLinkStatusAwait.matching(
                            source.routeMeshRuntime().observe(MESH, 8),
                            status -> status.isReady() && status.readyPeerCount() > 0)
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            source.relocate(
                    new ZLinkFrameworkRelocationOptions(
                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                            null,
                            Duration.ofMinutes(1)));
            await(captured);
            var accepted = request(source, moved, "held", Duration.ofMinutes(5));
            await(accepted.admitted());
            releaseCapture.complete(null);
            await(targetCommit.reached);
            if (scenario != ShutdownCase.BEFORE_COMMIT) {
                targetCommit.release.complete(null);
                awaitInitializationWait();
            }

            var targetErrors =
                    ZLinkSpotRuntimeTestAccess.dispatchErrors(
                            ZLinkFrameworkRuntimeTestAccess.spots(target));
            ZLinkTelemetryTestFence.awaitIdle();
            long errorsBeforeShutdown = targetErrors.reportedCount();
            long tracesBeforeShutdown = targetErrors.flow().tracedCount();
            int eventsBeforeShutdown = errorSink.size();
            assertFalse(accepted.toCompletableFuture().isDone());
            boolean expires = scenario == ShutdownCase.DEADLINE;
            var budget = expires ? Duration.ofSeconds(1) : WAIT;
            long started = System.nanoTime();
            if (scenario == ShutdownCase.HANDLER_FAILURE) {
                initializationGate.complete(null);
                await(handlerEntered);
            }
            var shutdown = target.shutdown(budget);
            if (scenario == ShutdownCase.HANDLER_FAILURE) {
                assertFalse(shutdown.toCompletableFuture().isDone());
                assertFalse(accepted.toCompletableFuture().isDone());
                handlerFailureGate.completeExceptionally(
                        new IllegalStateException("relocated request handler failed"));
            }
            if (scenario == ShutdownCase.BEFORE_COMMIT) {
                targetCommit.release.complete(null);
                awaitInitializationWait();
            }
            if (!expires) {
                if (scenario != ShutdownCase.HANDLER_FAILURE) {
                    assertFalse(shutdown.toCompletableFuture().isDone());
                }
                boolean fails = scenario == ShutdownCase.APPLICATION_FAILURE;
                if (scenario != ShutdownCase.HANDLER_FAILURE && fails) {
                    initializationGate.completeExceptionally(
                            new IllegalStateException("initialization failed during shutdown"));
                } else if (scenario != ShutdownCase.HANDLER_FAILURE) {
                    initializationGate.complete(null);
                }
                // Drain can cancel inventory removal after the authority is steady (§8.3).
                await(targetCommit.spotNormalized);
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, await(shutdown).outcome());
                assertEquals(1, targetInitializations.get());
                var result =
                        await(accepted.handle((reply, error) -> error == null ? reply : error));
                int requestErrors = 0;
                if (scenario == ShutdownCase.HANDLER_FAILURE) {
                    requestErrors =
                            Math.toIntExact(targetErrors.reportedCount() - errorsBeforeShutdown);
                    assertEquals(
                            1,
                            requestErrors,
                            errorSink.dispatchErrorsSince(eventsBeforeShutdown).toString());
                    var cause =
                            SpotActivationBase.unwrapCompletion(
                                    assertInstanceOf(Throwable.class, result));
                    var failure = assertInstanceOf(ZLinkFrameworkException.class, cause);
                    assertEquals(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, failure.kind());
                    assertEquals("The request failed.", failure.getMessage());
                } else if (result instanceof Throwable failure) {
                    var cause = SpotActivationBase.unwrapCompletion(failure);
                    var error = assertInstanceOf(ZLinkFrameworkException.class, cause);
                    assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, error.kind());
                    requestErrors = 1;
                } else {
                    assertEquals(TARGET + ":41", result);
                    assertEquals(List.of(TARGET), nodesThatRan("held"));
                }
                assertEquals(
                        errorsBeforeShutdown + requestErrors + (fails ? 1 : 0),
                        targetErrors.reportedCount());
                assertShutdownDiagnostics(
                        errorSink,
                        eventsBeforeShutdown,
                        tracesBeforeShutdown,
                        targetErrors,
                        requestErrors,
                        fails ? 1 : 0);
                return;
            }

            var termination = await(shutdown);
            assertTrue(System.nanoTime() - started >= budget.toNanos());
            assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, termination.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, termination.reason());
            assertFalse(initializationGate.isDone(), "the application stage is still pending");
            assertEquals(1, targetInitializations.get());
            assertEquals(errorsBeforeShutdown, targetErrors.reportedCount());
            assertShutdownDiagnostics(
                    errorSink, eventsBeforeShutdown, tracesBeforeShutdown, targetErrors, 0, 0);
            // Cutover is one-way (§4.4). The source still owns the pending request
            // and ends it at its own shutdown deadline (§14).
            await(source.shutdown(Duration.ofSeconds(2)));
            var failure =
                    SpotActivationBase.unwrapCompletion(
                            await(accepted.handle((reply, error) -> error)));
            if (!(failure instanceof CancellationException)
                    && !(failure instanceof ZLinkOperationCanceledException)) {
                var kind = assertInstanceOf(ZLinkFrameworkException.class, failure).kind();
                assertTrue(
                        kind == ZLinkFrameworkErrorKind.SHUTTING_DOWN
                                || kind == ZLinkFrameworkErrorKind.UNAVAILABLE,
                        () -> "unexpected held request failure: " + kind);
            }
            initializationGate.complete(null);
            assertFalse(targetCommit.progressRemoved.isDone(), "Ready must not settle the move");
            assertFalse(signal(TARGET, "tick").isDone());
            assertFalse(nodesThatRan("held").contains(TARGET));
        } finally {
            targetCommit.release.complete(null);
            releaseCapture.complete(null);
            initializationGate.cancel(false);
        }
    }

    /** Relocation §4.2: a unit that ends before relay readiness returns its work to the source. */
    @ParameterizedTest
    @EnumSource(Moved.class)
    @Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void unavailableTargetReturnsTheSealedWork(Moved moved) throws Exception {
        assertPreparationEnd(moved, PreparationEnd.TARGET_UNAVAILABLE, false);
    }

    static Stream<Arguments> preparationClosings() {
        return Arrays.stream(Moved.values())
                .flatMap(
                        moved ->
                                Stream.of(false, true)
                                        .map(bounded -> Arguments.of(moved, bounded)));
    }

    @ParameterizedTest
    @MethodSource("preparationClosings")
    @Timeout(value = 45, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void closingFollowsFailedPreparation(Moved moved, boolean bounded) throws Exception {
        assertPreparationEnd(moved, PreparationEnd.CAPTURE_FAILED, bounded);
    }

    @ParameterizedTest
    @EnumSource(Moved.class)
    @Timeout(value = 45, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void failureBeforePrepareSubmissionReturnsTheSealedWork(Moved moved) throws Exception {
        assertPreparationEnd(moved, PreparationEnd.PREPARE_FAILED, false);
    }

    private enum PreparationEnd {
        TARGET_UNAVAILABLE,
        CAPTURE_FAILED,
        PREPARE_FAILED
    }

    private void assertPreparationEnd(Moved moved, PreparationEnd end, boolean bounded)
            throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var sourceStore = new SourceStore(locations, OBJECT);
        var source =
                start(
                        options(
                                SOURCE,
                                sourceStore,
                                null,
                                ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                        new ZLinkFrameworkRuntimeTestAccess.Construction(),
                        end == PreparationEnd.TARGET_UNAVAILABLE
                                ? node ->
                                        ZLinkRelocatedWorkFixture.withoutAdmittedTargetsAfter(
                                                node, () -> captured.isDone())
                                : node -> node);
        var targetRestored = new CompletableFuture<Void>();
        restoreState =
                () -> {
                    targetRestored.complete(null);
                    return CompletableFuture.completedFuture(null);
                };
        boolean closing = false;
        try {
            serve(source);
            create(source, moved);
            var ready = observeSourceReady(sourceStore, moved);
            await(request(source, moved, "before the seal"));
            await(ready);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                    start(
                            options(
                                    TARGET,
                                    locations,
                                    endpoint,
                                    ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                            new ZLinkFrameworkRuntimeTestAccess.Construction())) {
                serve(target);
                ZLinkStatusAwait.matching(
                                source.routeMeshRuntime().observe(MESH, 8),
                                status -> status.isReady() && status.readyPeerCount() > 0)
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var lane = lane(source, moved);
                var relocation =
                        source.relocate(
                                new ZLinkFrameworkRelocationOptions(
                                        ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                        null,
                                        Duration.ofMinutes(1)));
                await(captured);
                var held = request(source, moved, "held");
                await(held.admitted());
                try {
                    sourceStore.failReads();
                    if (end == PreparationEnd.CAPTURE_FAILED) {
                        releaseCapture.completeExceptionally(
                                new IllegalStateException("source capture rejected"));
                    } else {
                        releaseCapture.complete(null);
                    }
                    await(relocation.handle((result, failure) -> null));

                    assertTrue(lane.steady(), "the owner keeps an open queue");
                    assertEquals(SOURCE, await(held));
                    assertEquals(List.of(SOURCE), nodesThatRan("held"));
                    assertFalse(targetRestored.isDone(), "PREPARE stays on the source");

                    if (end == PreparationEnd.CAPTURE_FAILED) {
                        closing = true;
                        if (bounded) {
                            var termination = await(source.shutdown(WAIT));
                            assertNotEquals(
                                    systems.zlink.framework.runtime.host
                                            .ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED,
                                    termination.reason());
                        } else {
                            await(
                                    CompletableFuture.runAsync(source::close)
                                            .handle((ignored, failure) -> null));
                        }
                        if (moved != Moved.ACTOR) {
                            assertEquals(List.of(SOURCE), nodesThatRan("closing"));
                        }
                    }
                } finally {
                    sourceStore.releaseReads();
                    if (!closing && !lane.steady()) {
                        closing = true;
                        await(source.shutdown(Duration.ofSeconds(2)));
                    }
                }
            }
        } finally {
            if (!closing) {
                source.close();
            }
        }
    }

    static Stream<Arguments> rejectedUnits() {
        return Stream.of(
                Arguments.of(Moved.ACTOR, false),
                Arguments.of(Moved.USER_SPOT, false),
                Arguments.of(Moved.USER_SPOT, true),
                Arguments.of(Moved.INSTANCE_SPOT, false));
    }

    @ParameterizedTest
    @MethodSource("rejectedUnits")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void explicitFailureReturnsWorkInQueueOrder(Moved moved, boolean perActor) throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var sourceStore = new SourceStore(locations, OBJECT);
        var sourceTimers = new HeldTimers();
        rejectRoomConfiguration = perActor;
        var releasePreparation = new CompletableFuture<Void>();
        restoreState =
                () -> {
                    sourceStore.holdReads();
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("restore rejected"));
                };
        Consumer<ZLinkUserSpotFactoryBuilder<Room>> configure =
                room -> {
                    if (perActor) {
                        room.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        room.recreateOnRelocation();
                    } else {
                        movesWithItsState(room);
                    }
                };
        try (var source =
                start(
                        options(SOURCE, sourceStore, null, configure),
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .spotTimerExecutor(sourceTimers.executor()))) {
            serve(source);
            create(source, moved);
            var ready = observeSourceReady(sourceStore, moved);
            await(request(source, moved, "start"));
            await(ready);
            awaitRun(SOURCE, "tick");
            sourceTimers.hold();
            await(request(source, moved, "before the seal"));
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                    start(
                            options(TARGET, locations, endpoint, configure),
                            new ZLinkFrameworkRuntimeTestAccess.Construction())) {
                var queue = lane(source, moved);
                try {
                    serve(target);
                    ZLinkStatusAwait.matching(
                                    source.routeMeshRuntime().observe(MESH, 8),
                                    status -> status.isReady() && status.readyPeerCount() > 0)
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var preparation = sourceStore.holdNextObjectWrite(releasePreparation);
                    var relocation =
                            source.relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(1)));
                    await(preparation);
                    var first = request(source, moved, "first");
                    await(first.admitted());
                    var second = request(source, moved, "second");
                    await(second.admitted());
                    var resumed = nextTick(SOURCE);
                    sourceTimers.release();
                    releaseCapture.complete(null);
                    releasePreparation.complete(null);
                    assertEquals(SOURCE, await(first));
                    assertEquals(SOURCE, await(second));
                    assertEquals(List.of(SOURCE), nodesThatRan("first"));
                    assertEquals(List.of(SOURCE), nodesThatRan("second"));
                    assertEquals(List.of("first", "second"), ORDER);
                    await(resumed);
                    assertTrue(queue.steady(), "the owner keeps an open queue");
                    sourceStore.failHeldReads();
                    await(relocation.handle((result, failure) -> null));
                } finally {
                    sourceStore.releaseReads();
                    sourceTimers.release();
                    releasePreparation.complete(null);
                    releaseCapture.complete(null);
                    if (!queue.steady()) await(source.shutdown(Duration.ofSeconds(2)));
                }
            }
        }
    }

    private static CompletionStage<Void> observeSourceReady(SourceStore store, Moved moved) {
        return moved == Moved.INSTANCE_SPOT
                ? store.observeReadySpot()
                : CompletableFuture.completedFuture(null);
    }

    /**
     * Relocation §4.2: the source ends its running timer callbacks before it seals. The callback
     * needs a turn of its own Spot to end.
     */
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void perActorSealFollowsTheRunningTimerCallback() throws Exception {
        PerActorBeat.started = new CompletableFuture<>();
        PerActorBeat.finish = new CompletableFuture<>();
        PerActorBeat.finished = new CompletableFuture<>();
        try (var host =
                start(
                        options(
                                SOURCE,
                                new ZLinkInMemoryLocationRepository(),
                                null,
                                factory -> {
                                    factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                                    factory.recreateOnRelocation();
                                }),
                        new ZLinkFrameworkRuntimeTestAccess.Construction())) {
            serve(host);
            await(host.spotManager().getOrCreate(OBJECT, "room").submit());
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(host);
            var context = spots.spotLifecycle().spotActivationFor(OBJECT).context;
            await(context.addTimer("beat", PERIOD, PerActorBeat.class, null));
            await(PerActorBeat.started);

            var finishedAtSeal = new CompletableFuture<Boolean>();
            var barrier = spots.spotLifecycle().relocationBarrier(OBJECT, spots.actorSessions());
            var seal =
                    barrier.sealAtTurnBoundary(
                                    preview -> {
                                        finishedAtSeal.complete(PerActorBeat.finished.isDone());
                                        return true;
                                    },
                                    () -> false)
                            .toCompletableFuture();
            // The turn after the first seal attempt; a sealed queue refuses it.
            var nextTurn =
                    context.serials
                            .spotQueue
                            .enqueueLifecycleBarrier(() -> CompletableFuture.completedFuture(null))
                            .handle((ignored, failure) -> null);
            await(CompletableFuture.anyOf(seal, nextTurn.toCompletableFuture()));
            PerActorBeat.finish.complete(
                    () -> request(host, Moved.USER_SPOT, "needed by the timer callback"));

            assertTrue(await(barrier.abortAsync(await(seal).orElseThrow())));
            assertTrue(await(finishedAtSeal), "the seal follows the running timer callback");
            assertEquals(List.of(SOURCE), nodesThatRan("needed by the timer callback"));
        }
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void firstRequestOnRelocatedEmptyUserSpotCanCloseIt() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source =
                start(
                        options(
                                SOURCE,
                                store,
                                null,
                                ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                        new ZLinkFrameworkRuntimeTestAccess.Construction())) {
            serve(source);
            create(source, Moved.USER_SPOT);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                    start(
                            options(
                                    TARGET,
                                    store,
                                    endpoint,
                                    ZLinkRelocatedWorkOwnershipTest::movesWithItsState),
                            new ZLinkFrameworkRuntimeTestAccess.Construction())) {
                serve(target);
                await(
                        ZLinkStatusAwait.matching(
                                source.routeMeshRuntime().observe(MESH, 8),
                                status -> status.isReady() && status.readyPeerCount() > 0));
                var relocation =
                        source.relocate(
                                new ZLinkFrameworkRelocationOptions(
                                        ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                        null,
                                        Duration.ofMinutes(1)));
                ZLinkRequestStage<String> reply;
                try {
                    // A completed Close can delete the authority before the source reads it.
                    closeReply = relocation.thenApply(ignored -> "requested");
                    await(captured);
                    reply = request(source, Moved.USER_SPOT, "close");
                    await(reply.admitted());
                } finally {
                    releaseCapture.complete(null);
                }
                assertEquals("requested", await(reply));
                assertTrue(await(requestedClose));
                assertEquals(
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome
                                .RELOCATED,
                        await(relocation).outcome());
            }
        }
    }

    /** Host relocation §7·§10.2: a PerActor User Spot and its members move through both stages. */
    @ParameterizedTest
    @Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {
                "none",
                "holdMarker",
                "holdProgress",
                "normalizeCommittedMarker",
                "removeAggregateProgress"
            })
    void perActorUserSpotMovesWithItsMembersAcrossHosts(String failOnce) throws Exception {
        var locations = new ZLinkInMemoryLocationStore();
        Consumer<ZLinkUserSpotFactoryBuilder<Room>> configure =
                room -> {
                    room.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                    room.recreateOnRelocation();
                };
        var targetCommit = new TargetCommit(() -> {});
        targetCommit.failOnce = failOnce;
        targetCommit.representativeKey = ZLinkAuthorityKeyCodec.spot(OBJECT);
        try {
            try (var source =
                    start(
                            options(SOURCE, locations, null, configure),
                            new ZLinkFrameworkRuntimeTestAccess.Construction())) {
                serve(source);
                await(source.spotManager().getOrCreate(OBJECT, "room").submit());
                for (var actorId : List.of("actor-1", "actor-2")) {
                    await(source.actorManager().create(actorId, "player").submit());
                    await(memberRequest(source, actorId, new JoinMember()));
                    await(signal(SOURCE, "joined:" + actorId));
                    var actor =
                            ZLinkFrameworkRuntimeTestAccess.spots(source)
                                    .actorSessions()
                                    .localActor(actorId)
                                    .orElseThrow();
                    assertEquals(OBJECT, actor.context().spotId().orElseThrow());
                }
                assertEquals(
                        SOURCE + ":5", await(memberRequest(source, "actor-1", new MemberState(5))));
                assertEquals(
                        SOURCE + ":11",
                        await(memberRequest(source, "actor-2", new MemberState(11))));

                var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
                try (var target =
                        start(
                                options(TARGET, locations, null, configure),
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .aggregateRelocationAuthorityStoreDecorator(
                                                targetCommit::hold))) {
                    serve(target);
                    var repository = targetCommit.targetStore;
                    ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH).connectPeer(endpoint);
                    ZLinkStatusAwait.matching(
                                    source.routeMeshRuntime().observe(MESH, 8),
                                    status -> status.isReady() && status.readyPeerCount() > 0)
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);

                    var relocation =
                            source.relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            Duration.ofMinutes(1)));
                    await(targetCommit.reached);
                    assertEquals(
                            SOURCE + ":14",
                            await(memberRequest(source, "actor-2", new MemberState(3))));
                    targetCommit.release.complete(null);

                    await(captured);
                    var heldActorId = capturedActorId.get();
                    assertNotNull(heldActorId);
                    boolean holdMarker = failOnce.equals("holdMarker");
                    if (holdMarker) {
                        targetCommit.heldMemberKey = ZLinkAuthorityKeyCodec.actor(heldActorId);
                        releaseCapture.complete(null);
                        await(targetCommit.cleanupFailed);
                        ZLinkFrameworkRuntimeTestAccess.awaitCleanupRetry(target, WAIT);
                        await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(target));
                        await(targetCommit.markerStarted);
                        await(targetCommit.spotNormalized);
                        await(targetCommit.progressRemoved);
                        var pendingKey = targetCommit.heldMemberKey;
                        assertPending(await(repository.read(pendingKey, () -> false)));
                        var blocked =
                                await(
                                        target.relocate(
                                                new ZLinkFrameworkRelocationOptions(
                                                        ZLinkFrameworkRelocationMode
                                                                .PLANNED_MAINTENANCE,
                                                        null,
                                                        Duration.ofMinutes(1))));
                        assertEquals(
                                systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome
                                        .BLOCKED,
                                blocked.outcome());
                        assertEquals(
                                systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason
                                        .OPERATION_IN_PROGRESS,
                                blocked.reason());
                    }
                    var held =
                            memberRequest(
                                    holdMarker ? target : source, heldActorId, new MemberState(1));
                    await(held.admitted());
                    if (!holdMarker) releaseCapture.complete(null);

                    var heldInitialValue = heldActorId.equals("actor-1") ? 5 : 14;
                    if (holdMarker) {
                        var key = targetCommit.heldMemberKey;
                        assertPending(await(repository.read(key, () -> false)));
                        assertEquals(TARGET + ":" + (heldInitialValue + 1), await(held));
                        assertEquals(1, heldMemberRequestCount.get());
                        targetCommit.markerReply.complete(null);
                    } else if (failOnce.equals("holdProgress")) {
                        await(targetCommit.progressStarted);
                    } else if (!failOnce.equals("none")) {
                        await(targetCommit.cleanupFailed);
                        ZLinkFrameworkRuntimeTestAccess.awaitCleanupRetry(target, WAIT);
                        await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(target));
                    }
                    if (!failOnce.equals("holdProgress")) {
                        await(targetCommit.progressRemoved);
                    }
                    assertEquals(
                            systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome
                                    .RELOCATED,
                            await(relocation).outcome());
                    assertEquals(TARGET + ":" + (heldInitialValue + 1), await(held));
                    assertEquals(1, heldMemberRequestCount.get());

                    var targetSpots = ZLinkFrameworkRuntimeTestAccess.spots(target);
                    for (var actorId : List.of("actor-1", "actor-2")) {
                        var actor = targetSpots.actorSessions().localActor(actorId).orElseThrow();
                        assertEquals(OBJECT, actor.context().spotId().orElseThrow());
                    }
                    assertEquals(
                            TARGET,
                            name(await(target.spotManager().find(OBJECT)).orElseThrow().nodeRid()));
                    var actor1Expected = (heldActorId.equals("actor-1") ? 6 : 5) + 2;
                    var actor2Expected = (heldActorId.equals("actor-2") ? 15 : 14) + 0;
                    assertEquals(
                            TARGET + ":" + actor1Expected,
                            await(memberRequest(target, "actor-1", new MemberState(2))));
                    assertEquals(
                            TARGET + ":" + actor2Expected,
                            await(memberRequest(target, "actor-2", new MemberState(0))));

                    await(target.actorManager().create("new-member", "player").submit());
                    assertEquals(
                            "joined", await(memberRequest(target, "new-member", new JoinMember())));
                    await(signal(TARGET, "joined:new-member"));
                    for (var id : List.of("actor-1", "actor-2", "new-member")) {
                        assertEquals("left", await(memberRequest(target, id, new LeaveMember())));
                    }
                    try (var next =
                            start(
                                    options(
                                            "next",
                                            locations,
                                            target.listenerStatus(
                                                            ZLinkListenerKind.ROUTE_MESH, MESH)
                                                    .endpoint(),
                                            configure),
                                    new ZLinkFrameworkRuntimeTestAccess.Construction())) {
                        serve(next);
                        var sender = ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH);
                        var recipient = ZLinkFrameworkRuntimeTestAccess.meshNode(next, MESH);
                        await(
                                ZLinkStatusAwait.matching(
                                        next.routeMeshRuntime().observe(MESH, 8),
                                        status -> status.isReady() && status.readyPeerCount() > 0));
                        var recipientId = recipient.status().routingId();
                        long start = System.nanoTime();
                        while (await(repository.listMeshNodes(MESH, ZLinkPageRequest.firstPage()))
                                .items()
                                .stream()
                                .noneMatch(
                                        node -> {
                                            var generation = node.lifecycleGeneration();
                                            return node.rid().equals(recipientId)
                                                    && sender.isCanonicalRelocationTargetAdmitted(
                                                            recipientId, generation);
                                        })) {
                            if (System.nanoTime() - start >= WAIT.toNanos()) {
                                fail("second source did not admit the next host");
                            }
                            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                        }
                        if (failOnce.equals("holdProgress")) {
                            assertFalse(targetCommit.progressReply.isDone());
                        }
                        var movedAgain =
                                await(
                                        target.relocate(
                                                new ZLinkFrameworkRelocationOptions(
                                                        ZLinkFrameworkRelocationMode
                                                                .PLANNED_MAINTENANCE,
                                                        null,
                                                        Duration.ofMinutes(1))));
                        assertEquals(
                                systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome
                                        .RELOCATED,
                                movedAgain.outcome(),
                                movedAgain::toString);
                        targetCommit.progressReply.complete(null);
                        var room = await(next.spotManager().find(OBJECT)).orElseThrow();
                        assertTrue(await(next.spotManager().close(room)));
                    }
                }
            }
        } finally {
            targetCommit.progressReply.complete(null);
            targetCommit.markerReply.complete(null);
            targetCommit.release.complete(null);
            releaseCapture.complete(null);
        }
    }

    private static void assertPending(Object read) {
        var row =
                assertInstanceOf(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot
                                .class,
                        read);
        assertNotNull(row.relocation());
        assertTrue(row.relocation().targetPublicationPending());
    }

    private static ZLinkRequestStage<String> memberRequest(
            ZLinkFrameworkRuntime host, String actorId, Object request) {
        return host.actorClient()
                .requestToActor(actorId, request)
                .timeout(WAIT)
                .submit(String.class);
    }

    static Stream<Arguments> closings() {
        return Arrays.stream(ClosingSpot.values())
                .flatMap(
                        spot ->
                                Arrays.stream(SealEnd.values())
                                        .map(end -> Arguments.of(spot, end)));
    }

    /** Host relocation §14: every seal end is followed by OnClosing of a Spot that closes. */
    @ParameterizedTest
    @MethodSource("closings")
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void closingFollowsTheEndOfTheSeal(ClosingSpot spot, SealEnd end) throws Exception {
        var moved = spot == ClosingSpot.INSTANCE ? Moved.INSTANCE_SPOT : Moved.USER_SPOT;
        try (var host =
                start(
                        options(
                                SOURCE,
                                new ZLinkInMemoryLocationRepository(),
                                null,
                                room -> {
                                    if (spot == ClosingSpot.PER_ACTOR) {
                                        room.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                                        room.recreateOnRelocation();
                                    } else movesWithItsState(room);
                                }),
                        new ZLinkFrameworkRuntimeTestAccess.Construction())) {
            serve(host);
            create(host, moved);
            await(request(host, moved, "start"));
            awaitRun(SOURCE, "tick");
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(host);
            var deadline = Instant.now().plus(WAIT);
            ZLinkUserSpotRelocationBarrier barrier;
            Supplier<CompletionStage<Void>> close;
            if (moved == Moved.USER_SPOT) {
                var activation = spots.spotLifecycle().spotActivationFor(OBJECT);
                barrier = activation.relocationBarrier(spots.actorSessions());
                close = () -> activation.closingStage(ZLinkSpotCloseReason.HOST_SHUTDOWN, deadline);
            } else {
                var activation = spots.instanceSpotActivations.get(OBJECT);
                barrier = activation.relocationBarrier(spots.actorSessions());
                close = () -> activation.closingStage(ZLinkSpotCloseReason.HOST_SHUTDOWN, deadline);
            }
            var seal =
                    await(barrier.sealAtTurnBoundary(preview -> true, () -> false)).orElseThrow();

            var closing = close.get();
            assertEquals(List.of(), nodesThatRan("closing"), "a sealed queue runs no callback");
            switch (end) {
                case QUEUE_RESTORED -> assertTrue(await(barrier.abortAsync(seal)));
                case QUEUE_COMMITTED -> {
                    var retained = await(barrier.retainCommit(seal)).orElseThrow();
                    await(retained.capture());
                    await(retained.complete());
                }
                case AUTHORITY_UNDECIDED ->
                        await(await(barrier.retainCommit(seal)).orElseThrow().discard());
            }
            assertDoesNotThrow(() -> await(closing), "closing follows the end of the seal");
            assertEquals(List.of(SOURCE), nodesThatRan("closing"), "OnClosing runs once");
        }
    }

    /** Keeps due timer tasks out of the queue while the seal is taken. */
    private static final class HeldTimers {
        private final ScheduledExecutorService delegate =
                Executors.newSingleThreadScheduledExecutor();
        private final List<Runnable> due = new ArrayList<>();
        private boolean holding;

        synchronized void hold() {
            holding = true;
        }

        void release() {
            List<Runnable> tasks;
            synchronized (this) {
                holding = false;
                tasks = List.copyOf(due);
                due.clear();
            }
            tasks.forEach(delegate::execute);
        }

        private synchronized void run(Runnable task) {
            if (holding) due.add(task);
            else task.run();
        }

        ScheduledExecutorService executor() {
            return (ScheduledExecutorService)
                    Proxy.newProxyInstance(
                            ScheduledExecutorService.class.getClassLoader(),
                            new Class<?>[] {ScheduledExecutorService.class},
                            (proxy, method, arguments) -> {
                                if (method.getName().equals("schedule")
                                        && arguments[0] instanceof Runnable task)
                                    arguments[0] = (Runnable) () -> run(task);
                                return ZLinkRelocatedWorkFixture.invoke(
                                        delegate, method, arguments);
                            });
        }
    }

    private static List<String> nodesThatRan(String item) {
        return RUNS.getOrDefault(item, List.of());
    }

    private static String name(RoutingId node) {
        return node.toString().startsWith(SOURCE) ? SOURCE : TARGET;
    }

    private static void ran(RoutingId rid, String item) {
        String node = name(rid);
        if (item.equals("first") || item.equals("second")) ORDER.add(item);
        RUNS.compute(
                item,
                (ignored, nodes) ->
                        nodes == null
                                ? List.of(node)
                                : Stream.concat(nodes.stream(), Stream.of(node)).toList());
        signal(node, item).complete(null);
    }

    private static CompletionStage<Void> ticked(RoutingId node, ZLinkTimerTick tick) {
        ran(node, "tick " + tick.deliveryIndex());
        signal(name(node), "tick").complete(null);
        return CompletableFuture.completedFuture(null);
    }

    private static CompletableFuture<Void> signal(String node, String item) {
        return SIGNALS.computeIfAbsent(node + " " + item, ignored -> new CompletableFuture<>());
    }

    private static void awaitRun(String owner, String item) {
        assertDoesNotThrow(
                () -> await(signal(owner, item)),
                () -> owner + " owns the object and runs: " + item);
    }

    private static CompletableFuture<Void> nextTick(String node) {
        var next = new CompletableFuture<Void>();
        SIGNALS.put(node + " tick", next);
        return next;
    }

    private static CompletionStage<byte[]> captureWhenReleased(byte... state) {
        captured.complete(null);
        return releaseCapture.thenApply(ignored -> state);
    }

    private static ZLinkSerialExecutionQueue lane(ZLinkFrameworkRuntime host, Moved moved)
            throws Exception {
        var spots = ZLinkFrameworkRuntimeTestAccess.spots(host);
        return switch (moved) {
            case ACTOR -> await(spots.actorSessions().actorRelocationLaneAsync(OBJECT));
            case USER_SPOT ->
                    spots.spotLifecycle().spotActivationFor(OBJECT).context.serials.spotQueue;
            case INSTANCE_SPOT -> spots.instanceSpotActivations.get(OBJECT).context.ownerQueue();
        };
    }

    private static void create(ZLinkFrameworkRuntime host, Moved moved) throws Exception {
        switch (moved) {
            case ACTOR -> await(host.actorManager().create(OBJECT, "player").submit());
            case USER_SPOT -> await(host.spotManager().getOrCreate(OBJECT, "room").submit());
            case INSTANCE_SPOT -> {}
        }
    }

    private static ZLinkRequestStage<String> request(
            ZLinkFrameworkRuntime host, Moved moved, String item) {
        return request(host, moved, item, WAIT);
    }

    private static ZLinkRequestStage<String> request(
            ZLinkFrameworkRuntime host, Moved moved, String item, Duration timeout) {
        return switch (moved) {
            case ACTOR ->
                    host.actorClient()
                            .requestToActor(OBJECT, new Work(item))
                            .timeout(timeout)
                            .submit(String.class);
            case USER_SPOT ->
                    host.route()
                            .requestToSpot(OBJECT, new Work(item))
                            .inMesh(MESH)
                            .timeout(timeout)
                            .submit(String.class);
            case INSTANCE_SPOT ->
                    host.route()
                            .requestToSpot(OBJECT, new Work(item))
                            .instanceSpot("instance")
                            .inMesh(MESH)
                            .timeout(timeout)
                            .submit(String.class);
        };
    }

    private static DefaultZLinkFrameworkOptions options(
            String rid,
            ZLinkLocationStore locations,
            String peer,
            Consumer<ZLinkUserSpotFactoryBuilder<Room>> room) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingIdPrefix(rid);
        if (peer != null) node.peerConnections().connect(peer);
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.preserveStateWith(PlayerState.class));
        objects.addSpotFactory("room", Room.class, room::accept);
        objects.addInstanceSpotFactory(
                "instance",
                Instance.class,
                factory -> factory.preserveStateWith(InstanceState.class));
        return options;
    }

    private static void movesWithItsState(ZLinkUserSpotFactoryBuilder<Room> room) {
        room.preserveStateWith(RoomState.class);
    }

    public record Work(String item) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;
        private int value;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        int value() {
            return value;
        }

        void add(int delta) {
            value += delta;
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class PlayerState implements ZLinkActorRelocationAdapter<Player> {
        @Override
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            capturedActorId.compareAndSet(null, actor.context().actorId());
            captured.complete(null);
            return releaseCapture.thenApply(
                    ignored -> Integer.toString(actor.value()).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            actor.value = Integer.parseInt(new String(state, StandardCharsets.UTF_8));
            return restoreState.get();
        }
    }

    public static final class RoomState implements ZLinkSpotRelocationAdapter<Room> {
        @Override
        public CompletionStage<byte[]> capture(
                Room spot, ZLinkRelocationCancellation cancellation) {
            return captureWhenReleased(spot.state.value);
        }

        @Override
        public CompletionStage<Void> restore(
                Room spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            spot.state.value = state[0];
            return restoreState.get();
        }
    }

    public static final class InstanceState implements ZLinkSpotRelocationAdapter<Instance> {
        @Override
        public CompletionStage<byte[]> capture(
                Instance spot, ZLinkRelocationCancellation cancellation) {
            return captureWhenReleased(spot.state.value);
        }

        @Override
        public CompletionStage<Void> restore(
                Instance spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            spot.state.value = state[0];
            return restoreState.get();
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(ActorWork.class);
            context.handlers().addHandler(JoinMemberHandler.class);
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

    private static final class WorkState {
        private byte value;

        CompletionStage<String> handle(
                RoutingId node, Work request, Supplier<CompletionStage<ZLinkTimer>> addTimer) {
            if (request.item().equals("start")) {
                value = 41;
            } else if (name(node).equals(TARGET)
                    && request.item().equals("held")
                    && failRelocatedHandler) {
                ORDER.add(request.item());
                ran(node, request.item());
                handlerEntered.complete(null);
                return handlerFailureGate.thenApply(ignored -> name(node));
            } else if (initializationFailure != null) {
                ORDER.add(request.item());
                ran(node, request.item());
                return CompletableFuture.completedFuture(name(node) + ":" + value++);
            }
            return ZLinkRelocatedWorkOwnershipTest.handle(node, request, addTimer);
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;
        private final WorkState state = new WorkState();

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            if (rejectRoomConfiguration && name(context.nodeRid()).equals(TARGET)) {
                restoreState.get().toCompletableFuture().join();
            }
            context.handlers().addHandler(RoomWork.class);
            context.handlers().addHandler(MemberStateHandler.class);
            context.handlers().addHandler(LeaveMemberHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            ran(context.nodeRid(), "closing");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return initialize(context.nodeRid());
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            signal(name(context.nodeRid()), "joined:" + actor.context().actorId()).complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;
        private final WorkState state = new WorkState();

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(InstanceWork.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return initialize(context.nodeRid());
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            ran(context.nodeRid(), "closing");
            return CompletableFuture.completedFuture(null);
        }
    }

    private static CompletionStage<String> handle(
            RoutingId node, Work request, Supplier<CompletionStage<ZLinkTimer>> addTimer) {
        ran(node, request.item());
        return request.item().equals("start")
                ? addTimer.get().thenApply(ignored -> name(node))
                : CompletableFuture.completedFuture(name(node));
    }

    private static void awaitInitializationWait() throws Exception {
        await(initializationEntered);
        if (initializationFailure != InitializationFailure.ASYNCHRONOUS
                && initializationFailure != InitializationFailure.PENDING) {
            return;
        }
        long start = System.nanoTime();
        while (initializationGate.getNumberOfDependents() == 0) {
            if (System.nanoTime() - start >= WAIT.toNanos()) {
                fail("target did not await initialization");
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private static CompletionStage<Void> initialize(RoutingId node) {
        if (!name(node).equals(TARGET)) return CompletableFuture.completedFuture(null);
        targetInitializations.incrementAndGet();
        initializationEntered.complete(null);
        InitializationFailure failure = initializationFailure;
        if (failure == null) return CompletableFuture.completedFuture(null);
        return switch (failure) {
            case SYNCHRONOUS -> throw new IllegalStateException("synchronous initialize failure");
            case CANCELLED ->
                    throw new CancellationException("application cancelled initialization");
            case CANCELLED_STAGE -> {
                initializationGate.cancel(false);
                yield initializationGate;
            }
            case ASYNCHRONOUS, PENDING -> initializationGate;
        };
    }

    private static final Duration PERIOD = Duration.ofMillis(5);

    public static final class ActorWork
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Work, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Work request) {
            return ZLinkRelocatedWorkOwnershipTest.handle(
                    spot.context().nodeRid(),
                    request,
                    () -> spot.context().addTimer("beat", PERIOD, ActorBeat.class, null));
        }
    }

    public record JoinMember() {}

    public static final class JoinMemberHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, JoinMember, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, JoinMember request) {
            actor.context().joinSpot(OBJECT).timeout(WAIT).defer();
            return CompletableFuture.completedFuture("joined");
        }
    }

    public record LeaveMember() {}

    public static final class LeaveMemberHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, LeaveMember, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, LeaveMember request) {
            return spot.context().leaveActor(actor).thenApply(ignored -> "left");
        }
    }

    public record MemberState(int delta) {}

    public static final class MemberStateHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, MemberState, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, MemberState request) {
            if (request.delta() == 1 && actor.context().actorId().equals(capturedActorId.get())) {
                heldMemberRequestCount.incrementAndGet();
            }
            actor.add(request.delta());
            return CompletableFuture.completedFuture(
                    name(spot.context().nodeRid()) + ":" + actor.value());
        }
    }

    public static final class RoomWork implements ZLinkSpotRequestHandler<Room, Work, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Work request) {
            if (request.item().equals("close")) {
                // Spot address messaging §7: Close waits for the requesting handler to end.
                requestedClose = spot.context().close();
                return closeReply;
            }
            return spot.state.handle(
                    spot.context().nodeRid(),
                    request,
                    () -> spot.context().addTimer("beat", PERIOD, RoomBeat.class, null));
        }
    }

    public static final class InstanceWork
            implements ZLinkSpotRequestHandler<Instance, Work, String> {
        @Override
        public CompletionStage<String> handle(Instance spot, Work request) {
            return spot.state.handle(
                    spot.context().nodeRid(),
                    request,
                    () -> spot.context().addTimer("beat", PERIOD, InstanceBeat.class, null));
        }
    }

    public static final class ActorBeat implements ZLinkSpotTimerHandler<ZLinkSpot<?>> {
        @Override
        public CompletionStage<Void> handle(ZLinkSpot<?> spot, ZLinkTimerTick tick) {
            return ticked(spot.context().nodeRid(), tick);
        }
    }

    public static final class RoomBeat implements ZLinkSpotTimerHandler<Room> {
        @Override
        public CompletionStage<Void> handle(Room spot, ZLinkTimerTick tick) {
            return ticked(spot.context().nodeRid(), tick);
        }
    }

    public static final class PerActorBeat implements ZLinkSpotTimerHandler<Room> {
        private static volatile CompletableFuture<Void> started;
        private static volatile CompletableFuture<Supplier<CompletionStage<String>>> finish;
        private static volatile CompletableFuture<Void> finished;

        @Override
        public CompletionStage<Void> handle(Room spot, ZLinkTimerTick tick) {
            if (!started.complete(null)) return CompletableFuture.completedFuture(null);
            return finish.thenCompose(Supplier::get).thenAccept(ignored -> finished.complete(null));
        }
    }

    public static final class InstanceBeat {
        public CompletionStage<Void> handle(Instance spot, ZLinkTimerTick tick) {
            return ticked(spot.context().nodeRid(), tick);
        }
    }
}
