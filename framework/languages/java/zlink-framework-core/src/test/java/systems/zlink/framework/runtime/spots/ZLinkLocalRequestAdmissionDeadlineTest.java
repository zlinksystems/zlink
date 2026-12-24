package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactoryTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceCompletionDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkTimerAdmissionTestRuntime;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkLocalRequestAdmissionDeadlineTest {
    private static final int IMMEDIATE_FAILURE_REQUEST_COUNT = 128;
    private static final AtomicInteger handled = new AtomicInteger();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deadlineEndsLocalAdmissionAndRemovesCapacityWaiter(boolean actor) throws Exception {
        verifyDeadline(actor, false);
    }

    @Test
    void directLocalSpotDeadlineEndsAdmissionAndRemovesCapacityWaiter() throws Exception {
        verifyDeadline(false, true);
    }

    private void verifyDeadline(boolean actor, boolean direct) throws Exception {
        handled.set(0);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.registration().inboundDispatch().setMaxQueuedApplicationJobs(1);
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var objects =
                options.addRouteMesh("deadline")
                        .listen("inproc://local-deadline-" + System.nanoTime())
                        .setRoutingId(RoutingId.from("local-deadline"))
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory("room", Room.class, f -> f.disableRelocation());
        objects.addActorFactory("actor", Actor.class, Factory.class, f -> f.disableRelocation());
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            awaitFixedRidRetry(runtime);
            runtime.spotManager()
                    .getOrCreate("room-a", "room")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            runtime.actorManager()
                    .create("actor-a", "actor")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var queue = options.registration().applicationJobQueue();
            var node = host.primaryNode();
            var target = host.spotLifecycle().spotActivationFor("room-a").backendSpot;
            var executor = Executors.newSingleThreadExecutor();
            try (var held =
                    queue.acquire(
                                    systems.zlink.framework.runtime.internal.dispatch
                                            .ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)) {
                var submitted =
                        executor.submit(
                                () ->
                                        direct
                                                ? directRequest(
                                                        node.entrySpot(),
                                                        target,
                                                        node.operationRegistry())
                                                : actor
                                                        ? runtime.actorClient()
                                                                .requestToActor(
                                                                        "actor-a", new Probe())
                                                                .timeout(Duration.ofMillis(100))
                                                                .submit(String.class)
                                                                .toCompletableFuture()
                                                        : runtime.route()
                                                                .requestToSpot(
                                                                        "room-a", new Probe())
                                                                .timeout(Duration.ofMillis(100))
                                                                .submit(String.class)
                                                                .toCompletableFuture());
                var result = submitted.get(2, TimeUnit.SECONDS);
                var atPublication = result.handle((value, error) -> queue.snapshot());
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> result.get(2, TimeUnit.SECONDS));
                if (direct) {
                    assertEquals(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause())
                                    .kind());
                } else {
                    assertEquals(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause())
                                    .kind(),
                            () ->
                                    failure.getCause().toString()
                                            + " cause="
                                            + failure.getCause().getCause());
                }
                assertEquals(0, atPublication.join().capacityWaiters());
                assertEquals(1, atPublication.join().permitsInUse());
                assertEquals(0, handled.get());
                assertEquals(1, queue.snapshot().permitsInUse());
                assertEquals(0, queue.snapshot().capacityWaiters());
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
            var followup =
                    actor
                            ? runtime.actorClient()
                                    .requestToActor("actor-a", new Probe())
                                    .timeout(Duration.ofSeconds(1))
                                    .submit(String.class)
                            : runtime.route()
                                    .requestToSpot("room-a", new Probe())
                                    .timeout(Duration.ofSeconds(1))
                                    .submit(String.class);
            assertEquals("reply", followup.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(1, handled.get());
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(0, queue.snapshot().capacityWaiters());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localCapacityWaitSeparatesAdmissionFromReply(boolean actor) throws Exception {
        heldReply = new CompletableFuture<>();
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            createLocalTargets(runtime);
            var queue = options.registration().applicationJobQueue();
            ZLinkRequestStage<String> result;
            try (var held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS)) {
                result = submitLocal(runtime, actor, Duration.ofSeconds(1), true);
                awaitCapacityWaiter(queue);
                assertFalse(result.admitted().toCompletableFuture().isDone());
                assertFalse(result.toCompletableFuture().isDone());
            }
            result.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertFalse(result.toCompletableFuture().isDone());
            heldReply.complete("reply");
            assertEquals("reply", result.toCompletableFuture().get(2, TimeUnit.SECONDS));
        } finally {
            heldReply.complete("reply");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localTimeoutBeforeAdmissionFailsBothStagesWithTheSameCause(boolean actor)
            throws Exception {
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            createLocalTargets(runtime);
            var queue = options.registration().applicationJobQueue();
            try (var held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS)) {
                var result = submitLocal(runtime, actor, Duration.ofMillis(100), false);
                var replyFailure =
                        assertThrows(
                                ExecutionException.class,
                                () -> result.toCompletableFuture().get(2, TimeUnit.SECONDS));
                var admissionFailure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        result.admitted()
                                                .toCompletableFuture()
                                                .get(2, TimeUnit.SECONDS));
                assertSame(replyFailure.getCause(), admissionFailure.getCause());
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, replyFailure.getCause())
                                .kind());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localCancellationBeforeAdmissionFailsBothStagesWithTheSameCause(boolean actor)
            throws Exception {
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            createLocalTargets(runtime);
            var queue = options.registration().applicationJobQueue();
            try (var held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS)) {
                var result = submitLocal(runtime, actor, Duration.ofSeconds(1), false);
                awaitCapacityWaiter(queue);
                assertTrue(result.toCompletableFuture().cancel(false));
                var replyFailure =
                        result.handle((ignored, failure) -> failure).toCompletableFuture().join();
                var admissionFailure =
                        result.admitted()
                                .handle((ignored, failure) -> failure)
                                .toCompletableFuture()
                                .join();
                assertInstanceOf(java.util.concurrent.CancellationException.class, replyFailure);
                assertSame(replyFailure, admissionFailure);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completedLocalCallsHaveIndependentAdmissionStages(boolean actor) throws Exception {
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            createLocalTargets(runtime);
            var first = submitLocal(runtime, actor, Duration.ofSeconds(1), false);
            assertEquals("reply", first.toCompletableFuture().get(2, TimeUnit.SECONDS));
            var second = submitLocal(runtime, actor, Duration.ofSeconds(1), false);
            assertEquals("reply", second.toCompletableFuture().get(2, TimeUnit.SECONDS));
            first.admitted()
                    .toCompletableFuture()
                    .obtrudeException(new IllegalStateException("caller mutation"));
            second.admitted().toCompletableFuture().join();
            assertEquals("reply", second.toCompletableFuture().join());
            var third = submitLocal(runtime, actor, Duration.ofSeconds(1), false);
            third.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals("reply", third.toCompletableFuture().get(2, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(60)
    void ownerRejectionBeforeQueueCommitFailsAdmissionWithTheReplyCause() throws Exception {
        var options = admissionOptions();
        long requestTime = System.nanoTime();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options,
                        ZLinkJavaBackendAdapterFactoryTestAccess.withMeshRequestClock(
                                () -> requestTime))) {
            createLocalTargets(runtime);
            var actor =
                    runtime.actorManager()
                            .find("actor-a")
                            .toCompletableFuture()
                            .get()
                            .orElseThrow();
            var queue = options.registration().applicationJobQueue();
            ZLinkRequestStage<String> result;
            try (var held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get()) {
                // One local waiter primes the queue's backlog event at its capacity of one.
                var sentinel =
                        queue.acquire(ZLinkApplicationJobQueue.Origin.LOCAL).toCompletableFuture();
                var enqueued = new CompletableFuture<Void>();
                var logger = Logger.getLogger(ZLinkApplicationJobQueue.class.getName());
                var observer =
                        new Handler() {
                            @Override
                            public void publish(LogRecord record) {
                                if (record.getMessage()
                                                .startsWith(
                                                        "zlink.runtime.host.local_job_backlog_exceeded")
                                        && queue.snapshot().capacityWaiters() == 2) {
                                    enqueued.complete(null);
                                }
                            }

                            @Override
                            public void flush() {}

                            @Override
                            public void close() {}
                        };
                logger.addHandler(observer);
                try {
                    result = submitLocal(runtime, true, Duration.ofSeconds(1), false);
                    CompletableFuture.anyOf(enqueued, result.toCompletableFuture()).get();
                    enqueued.get();
                    assertTrue(runtime.actorManager().destroy(actor).toCompletableFuture().get());
                    ZLinkActorRuntimeTestAccess.awaitTeardown(
                                    ZLinkFrameworkRuntimeTestAccess.actors(runtime), "actor-a")
                            .toCompletableFuture()
                            .get();
                    assertFalse(result.admitted().toCompletableFuture().isDone());
                } finally {
                    logger.removeHandler(observer);
                    sentinel.cancel(false);
                }
            }
            var replyFailure =
                    assertThrows(ExecutionException.class, result.toCompletableFuture()::get);
            var admissionFailure =
                    assertThrows(
                            ExecutionException.class, result.admitted().toCompletableFuture()::get);
            assertEquals(
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                    assertInstanceOf(ZLinkFrameworkException.class, replyFailure.getCause())
                            .kind());
            assertSame(replyFailure.getCause(), admissionFailure.getCause());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void handlerFailureAfterQueueCommitDoesNotFailAdmission(boolean actor) throws Exception {
        var failure = new IllegalStateException("handler failed after admission");
        heldReply = CompletableFuture.failedFuture(failure);
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            createLocalTargets(runtime);
            for (int index = 0; index < IMMEDIATE_FAILURE_REQUEST_COUNT; index++) {
                var result = submitLocal(runtime, actor, Duration.ofSeconds(1), true);
                assertThrows(
                        ExecutionException.class,
                        () -> result.toCompletableFuture().get(2, TimeUnit.SECONDS));
                assertDoesNotThrow(
                        () -> result.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void admissionContinuationOutsideHandlerStartsOutsideInfrastructureTurn() throws Exception {
        heldReply = new CompletableFuture<>();
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            try {
                createLocalTargets(runtime);
                var queue = options.registration().applicationJobQueue();
                ZLinkRequestStage<String> result;
                CompletionStage<String> continuation;
                try (var held =
                        queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS)) {
                    result = submitLocal(runtime, true, Duration.ofSeconds(1), true);
                    awaitCapacityWaiter(queue);
                    continuation =
                            result.admitted()
                                    .thenApply(
                                            ignored -> {
                                                assertFalse(
                                                        java.util.Arrays.stream(
                                                                        Thread.currentThread()
                                                                                .getStackTrace())
                                                                .anyMatch(
                                                                        frame ->
                                                                                frame.getMethodName()
                                                                                                .equals(
                                                                                                        "deliverGrant")
                                                                                        || frame.getMethodName()
                                                                                                .equals(
                                                                                                        "publishApplicationJob")),
                                                        "application continuation ran on the"
                                                                + " infrastructure publication stack");
                                                return runtime.route()
                                                        .requestToSpot("room-a", new Probe(false))
                                                        .submit_sync(String.class);
                                            });
                }
                assertEquals("reply", continuation.toCompletableFuture().get(2, TimeUnit.SECONDS));
                assertFalse(result.toCompletableFuture().isDone());
                heldReply.complete("reply");
                assertEquals("reply", result.toCompletableFuture().get(2, TimeUnit.SECONDS));
            } finally {
                heldReply.complete("reply");
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void pendingAdmissionJdkCombinatorRunsOutsideTheOwner(boolean actor, boolean any)
            throws Exception {
        heldReply = new CompletableFuture<>();
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            try {
                createLocalTargets(runtime);
                var queue = options.registration().applicationJobQueue();
                var ownerThread = new CompletableFuture<Thread>();
                var continuationThread = new CompletableFuture<Thread>();
                var dispatcherTurn = new AtomicReference<Boolean>();
                ZLinkRequestStage<String> result;
                CompletionStage<?> continuation;
                try (var held =
                        queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .join()) {
                    result = submitLocal(runtime, actor, Duration.ofSeconds(1), true);
                    ZLinkRequestStages.ownerAdmission(result)
                            .whenComplete(
                                    (ignored, failure) ->
                                            ownerThread.complete(Thread.currentThread()));
                    var view = result.admitted().toCompletableFuture();
                    assertFalse(view.isDone());
                    var combined =
                            any
                                    ? CompletableFuture.anyOf(view, new CompletableFuture<>())
                                    : CompletableFuture.allOf(view);
                    continuation =
                            combined.whenComplete(
                                    (ignored, failure) -> {
                                        dispatcherTurn.set(
                                                ZLinkServiceCompletionDispatcher
                                                        .isCurrentCompletion());
                                        continuationThread.complete(Thread.currentThread());
                                    });
                }
                // Wait on separate signals so the observing thread cannot help run the
                // combinator's completion. The held permit fixes registration before admission.
                assertNotSame(ownerThread.join(), continuationThread.join());
                continuation.toCompletableFuture().join();
                assertTrue(dispatcherTurn.get());
                assertFalse(result.toCompletableFuture().isDone());
                heldReply.complete("reply");
                assertEquals("reply", result.toCompletableFuture().join());
            } finally {
                heldReply.complete("reply");
            }
        }
    }

    @Test
    void queuedActorAdmissionDoesNotWaitForTheActiveHandlerTurn() throws Exception {
        heldReply = new CompletableFuture<>();
        var options = admissionOptions();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            try {
                createLocalTargets(runtime);
                var first = submitLocal(runtime, true, Duration.ofSeconds(1), true);
                first.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
                var second = submitLocal(runtime, true, Duration.ofSeconds(1), true);
                second.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(second.toCompletableFuture().isDone());
                heldReply.complete("reply");
                assertEquals("reply", first.toCompletableFuture().get(2, TimeUnit.SECONDS));
                assertEquals("reply", second.toCompletableFuture().get(2, TimeUnit.SECONDS));
            } finally {
                heldReply.complete("reply");
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,false",
        "false,true",
        "true,false",
        "true,true"
    })
    void pausedAcceptedRequestEndsOnDeadlineOrCancellation(boolean actor, boolean cancel)
            throws Exception {
        handled.set(0);
        receivedValues.clear();
        heldReply = new CompletableFuture<>();
        heldEntered = new CompletableFuture<>();
        var options = admissionOptions();
        var now = new AtomicLong();
        var store = new ZLinkInMemoryLocationStore();
        var locations =
                ZLinkTimerAdmissionTestRuntime.createWithManualHeartbeat(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(30),
                        ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                        ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                        now);
        // The handler is released first: the runtime waits for it, so a failed check would hang.
        try (var runtime =
                        ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                                options,
                                new ZLinkJavaBackendAdapterFactory(),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .hostLocationStore(store)
                                        .locationRuntime(locations));
                AutoCloseable release = () -> heldReply.complete("released")) {
            createLocalTargets(runtime);
            var active =
                    submitLocal(runtime, actor, Duration.ofSeconds(5), new Probe(true, "active"));
            heldEntered.get(2, TimeUnit.SECONDS);
            active.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertFalse(active.toCompletableFuture().isDone());
            var pending =
                    submitLocal(runtime, actor, Duration.ofSeconds(1), new Probe(false, "pending"));
            pending.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(1, handled.get());
            ZLinkTimerAdmissionTestRuntime.stall(locations, now);
            heldReply.complete("released");
            assertEquals("released", active.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(1, handled.get());
            var rejected = submitLocal(runtime, actor, Duration.ofSeconds(1), false);
            var rejection =
                    assertThrows(
                            ExecutionException.class,
                            () -> rejected.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, rejection.getCause()).kind());
            var admissionRejection =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    rejected.admitted()
                                            .toCompletableFuture()
                                            .get(2, TimeUnit.SECONDS));
            assertSame(rejection.getCause(), admissionRejection.getCause());
            assertEquals(1, options.registration().applicationJobQueue().snapshot().permitsInUse());
            assertEquals(
                    0, options.registration().applicationJobQueue().snapshot().capacityWaiters());
            assertEquals(1, handled.get());
            assertFalse(pending.toCompletableFuture().isDone());
            var terminals = new AtomicInteger();
            pending.whenComplete((value, failure) -> terminals.incrementAndGet());
            if (cancel) {
                assertTrue(pending.toCompletableFuture().cancel(false));
                assertThrows(
                        java.util.concurrent.CancellationException.class,
                        () -> pending.toCompletableFuture().join());
            } else {
                var expired =
                        assertThrows(
                                ExecutionException.class,
                                () -> pending.toCompletableFuture().get(2, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, expired.getCause()).kind());
            }
            assertEquals(
                    0,
                    options.registration()
                            .applicationJobQueue()
                            .snapshot()
                            .reservedSupplyPermits());
            assertEquals(
                    0,
                    options.registration()
                            .applicationJobQueue()
                            .snapshot()
                            .queuedApplicationJobs());
            assertEquals(0, options.registration().applicationJobQueue().snapshot().permitsInUse());
            assertEquals(
                    0, options.registration().applicationJobQueue().snapshot().capacityWaiters());
            assertTrue(
                    locations.renewOwnerLeaseOnce().toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(
                    "reply",
                    submitLocal(runtime, actor, Duration.ofSeconds(1), new Probe(false, "fresh"))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS));
            assertEquals(
                    3,
                    handled.get(),
                    "accepted work executes after resume despite caller completion");
            assertEquals(
                    java.util.List.of("active", "pending", "fresh"),
                    java.util.List.copyOf(receivedValues));
            assertEquals(
                    0,
                    options.registration()
                            .applicationJobQueue()
                            .snapshot()
                            .reservedSupplyPermits());
            assertEquals(
                    0,
                    options.registration()
                            .applicationJobQueue()
                            .snapshot()
                            .queuedApplicationJobs());
            assertEquals(0, options.registration().applicationJobQueue().snapshot().permitsInUse());
            assertEquals(
                    0, options.registration().applicationJobQueue().snapshot().capacityWaiters());
            assertEquals(1, terminals.get());
        } finally {
            heldReply.complete("cleanup");
            heldEntered = null;
        }
    }

    private DefaultZLinkFrameworkOptions admissionOptions() {
        var options = new DefaultZLinkFrameworkOptions();
        options.registration().inboundDispatch().setMaxQueuedApplicationJobs(1);
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var objects =
                options.addRouteMesh("admission")
                        .listen("inproc://admission-" + System.nanoTime())
                        .setRoutingId(RoutingId.from("admission-local"))
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory("room", Room.class, f -> f.disableRelocation());
        objects.addActorFactory("actor", Actor.class, Factory.class, f -> f.disableRelocation());
        return options;
    }

    private void createLocalTargets(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime) throws Exception {
        awaitFixedRidRetry(runtime);
        runtime.spotManager()
                .getOrCreate("room-a", "room")
                .submit()
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        runtime.actorManager()
                .create("actor-a", "actor")
                .submit()
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
    }

    private void awaitFixedRidRetry(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime) throws Exception {
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertTrue(
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    private ZLinkRequestStage<String> submitLocal(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime,
            boolean actor,
            Duration timeout,
            boolean hold) {
        return submitLocal(runtime, actor, timeout, new Probe(hold));
    }

    private ZLinkRequestStage<String> submitLocal(
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime runtime,
            boolean actor,
            Duration timeout,
            Probe probe) {
        return actor
                ? runtime.actorClient()
                        .requestToActor("actor-a", probe)
                        .timeout(timeout)
                        .submit(String.class)
                : runtime.route()
                        .requestToSpot("room-a", probe)
                        .timeout(timeout)
                        .submit(String.class);
    }

    private void awaitCapacityWaiter(ZLinkApplicationJobQueue queue) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(2),
                () -> {
                    while (queue.snapshot().capacityWaiters() == 0) Thread.sleep(1);
                });
    }

    private CompletableFuture<String> directRequest(
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot source,
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot target,
            ZLinkServiceOperationRegistry operations) {
        var operation =
                ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                        ZLinkServiceOperationIds.next());
        return operations
                .submit(
                        operation,
                        Duration.ofMillis(100),
                        () -> {
                            try (var part =
                                    systems.zlink.contracts.messaging.Message.from("probe")) {
                                return source.requestToSpot(
                                        RoutingId.from("local-deadline"),
                                        target.spotId(),
                                        target.lifecycleGeneration(),
                                        0L,
                                        MetadataFrame.getDefaultInstance(),
                                        java.util.List.of(part),
                                        operations,
                                        operation,
                                        null);
                            }
                        },
                        ZLinkBackendReceived::close)
                .thenApply(
                        reply -> {
                            try (reply) {
                                return reply.parts().getFirst().toUtf8String();
                            }
                        })
                .toCompletableFuture();
    }

    private static CompletableFuture<String> heldReply;
    private static CompletableFuture<Void> heldEntered;

    private static final java.util.Queue<String> receivedValues =
            new java.util.concurrent.ConcurrentLinkedQueue<>();

    public record Probe(boolean hold, String value) {
        public Probe(boolean hold) {
            this(hold, "probe");
        }

        public Probe() {
            this(false);
        }
    }

    public static final class Actor implements ZLinkActor {
        private final ZLinkActorContext context;

        public Actor(ZLinkActorContext context) {
            this.context = context;
        }

        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Actor(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Actor> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addHandler(ActorHandler.class);
        }

        public CompletionStage<Void> onJoinedActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Actor> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        public ZLinkSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addHandler(SpotHandler.class);
        }

        public CompletionStage<Void> onJoinedActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ActorHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Actor, Probe, String> {
        public CompletionStage<String> handle(
                Entry spot, Actor actor, ZLinkMessageContext context, Probe request) {
            handled.incrementAndGet();
            receivedValues.add(request.value());
            if (request.hold() && heldEntered != null) heldEntered.complete(null);
            return request.hold() ? heldReply : CompletableFuture.completedFuture("reply");
        }
    }

    public static final class SpotHandler implements ZLinkSpotRequestHandler<Room, Probe, String> {
        public CompletionStage<String> handle(Room spot, Probe request) {
            handled.incrementAndGet();
            receivedValues.add(request.value());
            if (request.hold() && heldEntered != null) heldEntered.complete(null);
            return request.hold() ? heldReply : CompletableFuture.completedFuture("reply");
        }
    }
}
