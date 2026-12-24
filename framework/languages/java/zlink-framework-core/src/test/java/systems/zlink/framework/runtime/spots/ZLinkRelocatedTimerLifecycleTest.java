package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkTimer;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

final class ZLinkRelocatedTimerLifecycleTest {
    @Test
    void constructorTimerDoesNotRunBeforeFactoryReturnsAndReadyPublication() throws Exception {
        constructorTimerStaysBehindPreparation(false);
    }

    @Test
    void targetConstructorTimerDoesNotRunBeforeFactoryReturns() throws Exception {
        constructorTimerStaysBehindPreparation(true);
    }

    private void constructorTimerStaysBehindPreparation(boolean target) throws Exception {
        ConstructorTimerSpot.entered = new CompletableFuture<>();
        ConstructorTimerSpot.release = new CompletableFuture<>();
        ConstructorTimerSpot.deliveries.set(0);
        ConstructorTimerInstance.ticked = new CompletableFuture<>();
        var configured = controlledOptions();
        var options = configured.options();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh")
                .listen("inproc://constructor-timer-" + UUID.randomUUID())
                .objects()
                .server()
                .addSpotFactory(
                        "constructor-timer",
                        ConstructorTimerSpot.class,
                        factory -> factory.disableRelocation());
        try (var controlled = new ControlledTimerRuntime(options, configured.serial());
                var creator = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var lifecycle = controlled.lifecycle;
            var preparing =
                    CompletableFuture.supplyAsync(
                            () ->
                                    (target
                                                    ? lifecycle.prepareRelocationReserved(
                                                            "mesh",
                                                            ConstructorTimerSpot.class,
                                                            "constructor-timer",
                                                            1,
                                                            ZLinkSpotTimerRelocationEnvelope.encode(
                                                                    new ZLinkSpotTimerRegistry
                                                                            .FrozenTimers(
                                                                            java.util.List.of())))
                                                    : lifecycle.prepareReserved(
                                                            "mesh",
                                                            ConstructorTimerSpot.class,
                                                            "constructor-timer",
                                                            1,
                                                            null))
                                            .toCompletableFuture()
                                            .join(),
                            creator);
            try {
                var context =
                        ConstructorTimerSpot.entered.get(3, java.util.concurrent.TimeUnit.SECONDS);
                var due = controlled.scheduler.due.poll(3, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(due);
                due.run();
                assertFalse(
                        preparing.isDone(), "the factory must still be held inside construction");
                assertEquals(
                        0,
                        ConstructorTimerSpot.deliveries.get(),
                        "actual timer callback started before the factory returned");
                ConstructorTimerSpot.release.complete(null);
                var prepared = preparing.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(0, ConstructorTimerSpot.deliveries.get());
                var hold =
                        target
                                ? lifecycle
                                        .beginReservedIngressHold(prepared)
                                        .toCompletableFuture()
                                        .get(3, java.util.concurrent.TimeUnit.SECONDS)
                                : null;
                if (target)
                    lifecycle
                            .completeRelocationReady(prepared)
                            .toCompletableFuture()
                            .get(3, java.util.concurrent.TimeUnit.SECONDS);
                lifecycle
                        .publishReserved(prepared, committed(prepared))
                        .toCompletableFuture()
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
                if (target) {
                    // Restoring the target envelope replaces constructor registrations.
                    lifecycle.publishReservedTimers(prepared);
                    lifecycle
                            .resumeReservedIngress(prepared, hold)
                            .toCompletableFuture()
                            .get(3, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(0, ConstructorTimerSpot.deliveries.get());
                } else {
                    ConstructorTimerInstance.ticked.get(3, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(1, ConstructorTimerSpot.deliveries.get());
                }
            } finally {
                ConstructorTimerSpot.release.complete(null);
                var prepared =
                        preparing
                                .handle((value, failure) -> value)
                                .get(3, java.util.concurrent.TimeUnit.SECONDS);
                if (prepared != null) {
                    if (lifecycle.spotActivationFor(prepared.spotId())
                            == prepared.created().activation())
                        lifecycle.retireClosed(prepared.created().activation());
                    lifecycle
                            .discardReserved(prepared)
                            .toCompletableFuture()
                            .get(3, java.util.concurrent.TimeUnit.SECONDS);
                }
            }
        }
    }

    @Test
    void instanceConstructorTimerDoesNotRunBeforeFactoryReturnsAndReadyIsPublished()
            throws Exception {
        ConstructorTimerSpot.entered = new CompletableFuture<>();
        ConstructorTimerSpot.release = new CompletableFuture<>();
        ConstructorTimerSpot.deliveries.set(0);
        ConstructorTimerInstance.ticked = new CompletableFuture<>();
        var configured = controlledOptions();
        var options = configured.options();
        var locationStore = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locationStore);
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.addRouteMesh("mesh")
                .listen("inproc://instance-constructor-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "constructor-instance",
                        ConstructorTimerInstance.class,
                        factory -> factory.disableRelocation());
        try (var controlled = new ControlledTimerRuntime(options, configured.serial())) {
            var first =
                    controlled
                            .framework
                            .route()
                            .requestToSpot(
                                    "constructor-instance-" + UUID.randomUUID(),
                                    new InstanceProbe())
                            .instanceSpot("constructor-instance")
                            .inMesh("mesh")
                            .timeout(Duration.ofSeconds(5))
                            .submit(InstanceReply.class)
                            .toCompletableFuture();
            try {
                var context =
                        ConstructorTimerSpot.entered.get(3, java.util.concurrent.TimeUnit.SECONDS);
                var due = controlled.scheduler.due.poll(3, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(due);
                due.run();
                assertFalse(first.isDone(), "the constructor must still be held");
                assertEquals(
                        0,
                        ConstructorTimerSpot.deliveries.get(),
                        "actual Instance timer callback started before the factory returned");
                ConstructorTimerSpot.release.complete(null);
                assertEquals(
                        new InstanceReply("constructor"),
                        first.get(3, java.util.concurrent.TimeUnit.SECONDS));
                ConstructorTimerInstance.ticked.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(1, ConstructorTimerSpot.deliveries.get());
            } finally {
                ConstructorTimerSpot.release.complete(null);
                first.handle((value, failure) -> null)
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
            }
        }
    }

    public static final class ConstructorTimerInstance
            implements systems.zlink.framework.spots.ZLinkInstanceSpot {
        static volatile CompletableFuture<Void> ticked;
        final systems.zlink.framework.spots.ZLinkInstanceSpotContext context;

        public ConstructorTimerInstance(
                systems.zlink.framework.spots.ZLinkInstanceSpotContext context) {
            this.context = context;
            context.addTimer(
                            "constructor-ready",
                            Duration.ofNanos(1),
                            ConstructorTimerHandler.class,
                            null)
                    .toCompletableFuture()
                    .join();
            ConstructorTimerSpot.entered.complete(context);
            ConstructorTimerSpot.release.join();
        }

        @Override
        public systems.zlink.framework.spots.ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(ConstructorInstanceHandler.class);
        }
    }

    public static final class ConstructorInstanceHandler
            implements systems.zlink.framework.spots.ZLinkSpotRequestHandler<
                    ConstructorTimerInstance, InstanceProbe, InstanceReply> {
        public CompletionStage<InstanceReply> handle(
                ConstructorTimerInstance spot, InstanceProbe request) {
            return CompletableFuture.completedFuture(new InstanceReply("constructor"));
        }
    }

    public static final class ConstructorTimerSpot extends ReadyTimerSpot {
        static CompletableFuture<Object> entered;
        static CompletableFuture<Void> release;
        static final java.util.concurrent.atomic.AtomicInteger deliveries =
                new java.util.concurrent.atomic.AtomicInteger();

        public ConstructorTimerSpot(ZLinkSpotContext context) {
            super(context);
            context.addTimer(
                            "constructor-ready",
                            Duration.ofNanos(1),
                            ConstructorTimerHandler.class,
                            null)
                    .toCompletableFuture()
                    .join();
            entered.complete(context);
            release.join();
        }

        @Override
        public CompletionStage<systems.zlink.framework.spots.ZLinkSpotCreateResponse> onCreate(
                systems.zlink.framework.messaging.ZLinkMessage request) {
            return CompletableFuture.completedFuture(
                    systems.zlink.framework.spots.ZLinkSpotCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ConstructorTimerHandler {
        public CompletionStage<Void> handle(
                Object spot, systems.zlink.framework.spots.ZLinkTimerTick tick) {
            ConstructorTimerSpot.deliveries.incrementAndGet();
            if (ConstructorTimerInstance.ticked != null)
                ConstructorTimerInstance.ticked.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    @Test
    void relocationTargetKeepsPendingTickAndCloseBehindItsExistingStagingSeal() throws Exception {
        var configured = controlledOptions();
        var options = configured.options();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("mesh")
                .listen("inproc://target-ready-" + UUID.randomUUID())
                .objects()
                .server()
                .addSpotFactory(
                        "target-timer",
                        TargetTimerSpot.class,
                        factory -> factory.disableRelocation());
        var old = ZLinkRelocatedTimerRebindTest.snapshot(true).timers().getFirst();
        var envelope =
                ZLinkSpotTimerRelocationEnvelope.encode(
                        new ZLinkSpotTimerRegistry.FrozenTimers(
                                java.util.List.of(
                                        new ZLinkSpotTimerRegistry.TimerSnapshot(
                                                old.name(),
                                                ReadyTimerHandler.class,
                                                old.schedule(),
                                                old.nextScheduledAt(),
                                                old.pendingTick()))));
        try (var controlled = new ControlledTimerRuntime(options, configured.serial())) {
            var lifecycle = controlled.lifecycle;
            var prepared =
                    lifecycle
                            .prepareRelocationReserved(
                                    "mesh", TargetTimerSpot.class, "target-timer", 1, envelope)
                            .toCompletableFuture()
                            .get(3, java.util.concurrent.TimeUnit.SECONDS);
            boolean published = false;
            try {
                var spot = (TargetTimerSpot) lifecycle.preparedSpot(prepared);
                lifecycle
                        .completeRelocationReady(prepared)
                        .toCompletableFuture()
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
                spot.closeRequested = spot.context().close();
                assertEquals(0, spot.ticks);
                assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                var hold =
                        lifecycle
                                .beginReservedIngressHold(prepared)
                                .toCompletableFuture()
                                .get(3, java.util.concurrent.TimeUnit.SECONDS);
                lifecycle
                        .publishReserved(prepared, committed(prepared))
                        .toCompletableFuture()
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
                published = true;
                lifecycle.publishReservedTimers(prepared);
                assertEquals(
                        0,
                        spot.ticks,
                        "timer publication must retain the existing target staging seal");
                assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                lifecycle
                        .resumeReservedIngress(prepared, hold)
                        .toCompletableFuture()
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
                spot.ticked.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertFalse(
                        spot.closeRequested
                                .toCompletableFuture()
                                .get(3, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(
                        1,
                        spot.ticks,
                        "the pending actual callback must run after staging publication completes");
            } finally {
                if (published) lifecycle.retireClosed(prepared.created().activation());
                lifecycle
                        .discardReserved(prepared)
                        .toCompletableFuture()
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
            }
        }
    }

    public static final class TargetTimerSpot extends ReadyTimerSpot {
        public TargetTimerSpot(ZLinkSpotContext context) {
            super(context);
        }

        @Override
        public void configure() {
            context()
                    .addTimer("restored", Duration.ofDays(2), ReadyTimerHandler.class, null)
                    .toCompletableFuture()
                    .join();
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return CompletableFuture.completedFuture(null);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "SPOT_WIDE,READY,false", "PER_ACTOR,READY,false",
        "SPOT_WIDE,READY,true", "PER_ACTOR,READY,true",
        "SPOT_WIDE,REJECTED,true", "PER_ACTOR,REJECTED,true",
        "SPOT_WIDE,FAILED,true", "PER_ACTOR,FAILED,true"
    })
    void newlyPreparedSpotDoesNotRunTimerBeforeReadyPublication(
            systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode mode,
            PreparationOutcome outcome,
            boolean requestClose)
            throws Exception {
        ReadyTimerSpot.entered = new CompletableFuture<>();
        ReadyTimerSpot.creation = new CompletableFuture<>();
        ReadyTimerSpot.initialization = new CompletableFuture<>();
        ReadyTimerSpot.requestClose = requestClose;
        var configured = controlledOptions();
        var options = configured.options();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.addRouteMesh("mesh")
                .listen("inproc://timer-ready-" + UUID.randomUUID())
                .objects()
                .server()
                .addSpotFactory(
                        "ready-timer",
                        ReadyTimerSpot.class,
                        factory -> {
                            factory.recreateOnRelocation();
                            factory.executionMode(mode);
                        });
        try (var controlled = new ControlledTimerRuntime(options, configured.serial())) {
            var scheduler = controlled.scheduler;
            var lifecycle = controlled.lifecycle;
            ZLinkSpotLifecycle.PreparedUserSpot prepared = null;
            CompletionStage<ZLinkSpotLifecycle.PreparedUserSpot> preparing = null;
            var publication = new CompletableFuture<Void>();
            CompletionStage<Void> published = null;
            try {
                preparing =
                        lifecycle.prepareReserved(
                                "mesh", ReadyTimerSpot.class, "ready-timer", 1, null);
                var spot = ReadyTimerSpot.entered.get(3, java.util.concurrent.TimeUnit.SECONDS);
                if (requestClose) spot.closeRequested = spot.context().close();
                var due = scheduler.due.poll(3, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(due, "registered timer must have a platform expiration");
                due.run();
                assertFalse(
                        preparing.toCompletableFuture().isDone(),
                        "creation callback must still be held");
                assertEquals(0, spot.ticks, "timer callback started before Ready publication");
                if (requestClose) assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                if (outcome == PreparationOutcome.REJECTED) {
                    ReadyTimerSpot.creation.complete(
                            systems.zlink.framework.spots.ZLinkSpotCreateResponse.reject());
                    prepared =
                            preparing
                                    .toCompletableFuture()
                                    .get(3, java.util.concurrent.TimeUnit.SECONDS);
                    assertFalse(prepared.created().response().accepted());
                    assertNull(prepared.created().activation());
                } else {
                    ReadyTimerSpot.creation.complete(
                            systems.zlink.framework.spots.ZLinkSpotCreateResponse.accept());
                    if (outcome == PreparationOutcome.FAILED) {
                        var failure = new IllegalStateException("initialization failed");
                        ReadyTimerSpot.initialization.completeExceptionally(failure);
                        var pending = preparing;
                        assertSame(
                                failure,
                                rootCause(
                                        assertThrows(
                                                CompletionException.class,
                                                () -> pending.toCompletableFuture().join())));
                    } else {
                        ReadyTimerSpot.initialization.complete(null);
                        prepared =
                                preparing
                                        .toCompletableFuture()
                                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
                        var ready = prepared;
                        published =
                                publication.thenCompose(
                                        ignored ->
                                                lifecycle.publishReserved(ready, committed(ready)));
                        assertFalse(
                                published.toCompletableFuture().isDone(),
                                "Ready publication must still be held");
                        assertEquals(
                                0, spot.ticks, "timer callback started before Ready publication");
                        if (requestClose)
                            assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                        publication.complete(null);
                        published.toCompletableFuture().join();
                        spot.ticked.get(3, java.util.concurrent.TimeUnit.SECONDS);
                        assertEquals(
                                1, spot.ticks, "Ready publication must release the pending tick");
                    }
                }
                if (requestClose)
                    assertFalse(
                            spot.closeRequested
                                    .toCompletableFuture()
                                    .get(3, java.util.concurrent.TimeUnit.SECONDS),
                            "this synthetic reservation has no Store authority to Close");
                if (outcome != PreparationOutcome.READY) {
                    assertEquals(0, spot.ticks, "discarded timer callback must never start");
                }
            } finally {
                ReadyTimerSpot.creation.complete(
                        systems.zlink.framework.spots.ZLinkSpotCreateResponse.reject());
                ReadyTimerSpot.initialization.complete(null);
                publication.complete(null);
                if (published != null) published.toCompletableFuture().join();
                if (prepared == null
                        && preparing != null
                        && !preparing.toCompletableFuture().isCompletedExceptionally())
                    prepared = preparing.toCompletableFuture().join();
                if (prepared != null && prepared.created().activation() != null) {
                    if (lifecycle.spotActivationFor(prepared.spotId())
                            == prepared.created().activation())
                        lifecycle.retireClosed(prepared.created().activation());
                    lifecycle.discardReserved(prepared).toCompletableFuture().join();
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void readyCommitPrecedesDispatchEvenWhenTheFirstCallerCancels(boolean cancel) throws Exception {
        ReadyTimerInstance.initialized = new CompletableFuture<>();
        ReadyTimerInstance.initializeRelease = new CompletableFuture<>();
        ReadyTimerInstance.handlerStarted = new CompletableFuture<>();
        ReadyTimerInstance.handlerRelease = new CompletableFuture<>();
        ReadyTimerInstance.tickStarted = new CompletableFuture<>();
        ReadyTimerInstance.joinedEntered = new CompletableFuture<>();
        ReadyTimerInstance.handlerFails = false;
        ReadyTimerInstance.requestClose = false;
        var configured = controlledOptions();
        var options = configured.options();
        var locations = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locations);
        options.addRouteMesh("mesh")
                .listen("inproc://instance-before-ready-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "ready-instance",
                        ReadyTimerInstance.class,
                        factory -> factory.disableRelocation());
        var original =
                new systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderLocationRepository(locations);
        var commit = new CompletableFuture<Void>();
        var publish = new CompletableFuture<Void>();
        var repository =
                (systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                original.getClass().getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkLocationRepository.class
                                },
                                (proxy, method, arguments) -> {
                                    java.util.function.Supplier<CompletionStage<?>> invoke =
                                            () -> {
                                                try {
                                                    return (CompletionStage<?>)
                                                            method.invoke(original, arguments);
                                                } catch (
                                                        java.lang.reflect.InvocationTargetException
                                                                failure) {
                                                    return CompletableFuture.failedFuture(
                                                            failure.getCause());
                                                } catch (IllegalAccessException failure) {
                                                    return CompletableFuture.failedFuture(failure);
                                                }
                                            };
                                    if (method.getName().equals("commit")) {
                                        commit.complete(null);
                                        return publish.thenCompose(ignored -> invoke.get());
                                    }
                                    return invoke.get();
                                });
        try (var controlled =
                new ControlledTimerRuntime(options, configured.serial(), repository)) {
            String spotId = "ready-instance-" + UUID.randomUUID();
            java.util.function.Function<String, CompletableFuture<InstanceReply>> request =
                    label ->
                            controlled
                                    .framework
                                    .route()
                                    .requestToSpot(spotId, new InstanceProbe(label))
                                    .instanceSpot("ready-instance")
                                    .inMesh("mesh")
                                    .timeout(Duration.ofSeconds(5))
                                    .submit(InstanceReply.class)
                                    .toCompletableFuture();
            var first = request.apply("first");
            try {
                var spot =
                        ReadyTimerInstance.initialized.get(
                                3, java.util.concurrent.TimeUnit.SECONDS);
                var second = request.apply("second");
                ReadyTimerInstance.initializeRelease.complete(null);
                commit.get(3, java.util.concurrent.TimeUnit.SECONDS);
                if (cancel) assertTrue(first.cancel(false));
                var third = request.apply("third");
                assertFalse(ReadyTimerInstance.handlerStarted.isDone());
                assertTrue(spot.entered.isEmpty());
                assertFalse(second.isDone());
                assertFalse(third.isDone());
                publish.complete(null);
                ReadyTimerInstance.handlerStarted.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(java.util.List.of("first"), spot.entered);
                assertFalse(second.isDone());
                assertFalse(third.isDone());
                ReadyTimerInstance.handlerRelease.complete(null);
                if (!cancel)
                    assertEquals(
                            new InstanceReply("first"),
                            first.get(3, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(
                        new InstanceReply("second"),
                        second.get(3, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(
                        new InstanceReply("third"),
                        third.get(3, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(java.util.List.of("first", "second", "third"), spot.entered);
            } finally {
                ReadyTimerInstance.initializeRelease.complete(null);
                publish.complete(null);
                ReadyTimerInstance.handlerRelease.complete(null);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,false,none",
        "false,true,none",
        "true,false,none",
        "true,true,none",
        "false,true,initialize",
        "false,true,admission"
    })
    @SuppressWarnings("unchecked")
    void coldInstanceKeepsTimerAndCloseBehindFirstTerminal(
            boolean handlerFails, boolean requestClose, String failedTransition) throws Exception {
        ReadyTimerInstance.initialized = new CompletableFuture<>();
        ReadyTimerInstance.initializeRelease = new CompletableFuture<>();
        ReadyTimerInstance.handlerStarted = new CompletableFuture<>();
        ReadyTimerInstance.handlerRelease = new CompletableFuture<>();
        ReadyTimerInstance.tickStarted = new CompletableFuture<>();
        ReadyTimerInstance.joinedEntered = new CompletableFuture<>();
        ReadyTimerInstance.handlerFails = handlerFails;
        ReadyTimerInstance.requestClose = requestClose;
        var configured = controlledOptions();
        var options = configured.options();
        var locationStore = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locationStore);
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addRouteMesh("mesh")
                .listen("inproc://instance-timer-ready-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "ready-instance",
                        ReadyTimerInstance.class,
                        factory -> factory.disableRelocation());
        String spotId = "ready-instance-" + UUID.randomUUID();
        var initializationFailure =
                new IllegalStateException("initialization " + failedTransition + " failed");
        var original =
                new systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderLocationRepository(locationStore);
        try (var controlled = new ControlledTimerRuntime(options, configured.serial(), original)) {
            var host = controlled.host;
            var first =
                    controlled
                            .framework
                            .route()
                            .requestToSpot(spotId, new InstanceProbe())
                            .instanceSpot("ready-instance")
                            .inMesh("mesh")
                            .timeout(Duration.ofSeconds(5))
                            .submit(InstanceReply.class)
                            .toCompletableFuture();
            try {
                var spot =
                        ReadyTimerInstance.initialized.get(
                                3, java.util.concurrent.TimeUnit.SECONDS);
                if (requestClose) spot.closeRequested = spot.context().close();
                var due = controlled.scheduler.due.poll(3, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(due);
                due.run();
                assertEquals(0, spot.ticks);
                assertFalse(ReadyTimerInstance.handlerStarted.isDone());
                if (requestClose) assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                if (failedTransition.equals("initialize") || failedTransition.equals("admission")) {
                    if (failedTransition.equals("initialize")) {
                        ReadyTimerInstance.initializeRelease.completeExceptionally(
                                initializationFailure);
                    } else {
                        controlled.markDraining();
                        ReadyTimerInstance.initializeRelease.complete(null);
                    }
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> first.get(3, java.util.concurrent.TimeUnit.SECONDS));
                    if (failedTransition.equals("initialize") || failedTransition.equals("admission")) {
                        assertFalse(
                                spot.closeRequested
                                        .toCompletableFuture()
                                        .get(3, java.util.concurrent.TimeUnit.SECONDS));
                    }
                    assertFalse(ReadyTimerInstance.handlerStarted.isDone());
                    assertEquals(0, spot.ticks);
                    return;
                }
                ReadyTimerInstance.initializeRelease.complete(null);
                ReadyTimerInstance.handlerStarted.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(0, spot.ticks, "timer must wait for the first handler");
                if (requestClose) assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                ReadyTimerInstance.handlerRelease.complete(null);
                if (requestClose) {
                    assertTrue(
                            spot.closeRequested
                                    .toCompletableFuture()
                                    .get(3, java.util.concurrent.TimeUnit.SECONDS));
                    assertEquals(
                            0,
                            spot.ticks,
                            "Close accepted before the timer disposes its pending registration");
                } else {
                    ReadyTimerInstance.tickStarted.get(3, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(1, spot.ticks);
                }
                if (handlerFails) {
                    var failure =
                            assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () -> first.get(3, java.util.concurrent.TimeUnit.SECONDS));
                    assertTrue(failure.getCause().getMessage().contains("first handler failed"));
                } else
                    assertEquals(
                            new InstanceReply("first"),
                            first.get(3, java.util.concurrent.TimeUnit.SECONDS));
            } finally {
                ReadyTimerInstance.initializeRelease.complete(null);
                ReadyTimerInstance.handlerRelease.complete(null);
                first.handle((ignored, failure) -> null)
                        .get(3, java.util.concurrent.TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void uncommittedActivationIsInvisibleAndCommitFailureSkipsOnClosing() throws Exception {
        ReadyTimerInstance.initialized = new CompletableFuture<>();
        ReadyTimerInstance.initializeRelease = new CompletableFuture<>();
        ReadyTimerInstance.handlerStarted = new CompletableFuture<>();
        ReadyTimerInstance.handlerRelease = new CompletableFuture<>();
        ReadyTimerInstance.tickStarted = new CompletableFuture<>();
        ReadyTimerInstance.joinedEntered = new CompletableFuture<>();
        ReadyTimerInstance.handlerFails = false;
        ReadyTimerInstance.requestClose = false;
        var configured = controlledOptions();
        var options = configured.options();
        var locations = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locations);
        options.addRouteMesh("mesh")
                .listen("inproc://instance-uncommitted-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "ready-instance",
                        ReadyTimerInstance.class,
                        factory -> factory.disableRelocation());
        var original =
                new systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderLocationRepository(locations);
        var commitEntered = new CompletableFuture<Void>();
        var commitRelease = new CompletableFuture<Void>();
        var repository =
                (systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                original.getClass().getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkLocationRepository.class
                                },
                                (proxy, method, arguments) -> {
                                    java.util.function.Supplier<CompletionStage<?>> invoke =
                                            () -> {
                                                try {
                                                    return (CompletionStage<?>)
                                                            method.invoke(original, arguments);
                                                } catch (
                                                        java.lang.reflect.InvocationTargetException
                                                                failure) {
                                                    return CompletableFuture.failedFuture(
                                                            failure.getCause());
                                                } catch (IllegalAccessException failure) {
                                                    return CompletableFuture.failedFuture(failure);
                                                }
                                            };
                                    if (method.getName().equals("commit")) {
                                        commitEntered.complete(null);
                                        return commitRelease.thenCompose(ignored -> invoke.get());
                                    }
                                    return invoke.get();
                                });
        try (var controlled =
                new ControlledTimerRuntime(options, configured.serial(), repository)) {
            String spotId = "ready-instance-" + UUID.randomUUID();
            var first =
                    controlled
                            .framework
                            .route()
                            .requestToSpot(spotId, new InstanceProbe("first"))
                            .instanceSpot("ready-instance")
                            .inMesh("mesh")
                            .timeout(Duration.ofSeconds(5))
                            .submit(InstanceReply.class)
                            .toCompletableFuture();
            try {
                var spot =
                        ReadyTimerInstance.initialized.get(
                                3, java.util.concurrent.TimeUnit.SECONDS);
                ReadyTimerInstance.initializeRelease.complete(null);
                commitEntered.get(3, java.util.concurrent.TimeUnit.SECONDS);

                // Must not be visible in active count or activation map (used by move candidates
                // and shutdown notifyClosing) while Ready commit has not succeeded.
                assertEquals(
                        0,
                        controlled.host.activeInstanceSpotCount(),
                        "uncommitted Instance Spot must not be counted as active");
                assertTrue(
                        controlled.host.instanceSpotActivations.isEmpty(),
                        "uncommitted Instance Spot must not be registered before Ready commit");

                var closing =
                        controlled
                                .host
                                .notifyClosing(java.time.Instant.now().plusSeconds(5))
                                .toCompletableFuture();
                commitRelease.completeExceptionally(new IllegalStateException("commit failed"));
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> first.get(3, java.util.concurrent.TimeUnit.SECONDS));
                closing.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(
                        0,
                        spot.closingCalls.get(),
                        "OnClosing must not be called for a Spot whose Ready commit failed");
                assertEquals(0, controlled.host.activeInstanceSpotCount());
            } finally {
                ReadyTimerInstance.initializeRelease.complete(null);
                commitRelease.completeExceptionally(new IllegalStateException("cleanup"));
                ReadyTimerInstance.handlerRelease.complete(null);
            }
        }
    }

    @Test
    void closeRequestedDuringInitializeSucceedsEvenWhenHostDrainsAfterReady() throws Exception {
        ReadyTimerInstance.initialized = new CompletableFuture<>();
        ReadyTimerInstance.initializeRelease = new CompletableFuture<>();
        ReadyTimerInstance.handlerStarted = new CompletableFuture<>();
        ReadyTimerInstance.handlerRelease = new CompletableFuture<>();
        ReadyTimerInstance.tickStarted = new CompletableFuture<>();
        ReadyTimerInstance.joinedEntered = new CompletableFuture<>();
        ReadyTimerInstance.handlerFails = false;
        ReadyTimerInstance.requestClose = true;
        var configured = controlledOptions();
        var options = configured.options();
        var locations = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locations);
        options.addRouteMesh("mesh")
                .listen("inproc://instance-close-drain-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "ready-instance",
                        ReadyTimerInstance.class,
                        factory -> factory.disableRelocation());
        var original =
                new systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderLocationRepository(locations);
        try (var controlled = new ControlledTimerRuntime(options, configured.serial(), original)) {
            String spotId = "ready-instance-" + UUID.randomUUID();
            var first =
                    controlled
                            .framework
                            .route()
                            .requestToSpot(spotId, new InstanceProbe("first"))
                            .instanceSpot("ready-instance")
                            .inMesh("mesh")
                            .timeout(Duration.ofSeconds(5))
                            .submit(InstanceReply.class)
                            .toCompletableFuture();
            try {
                var spot =
                        ReadyTimerInstance.initialized.get(
                                3, java.util.concurrent.TimeUnit.SECONDS);
                spot.closeRequested = spot.context().close();
                ReadyTimerInstance.initializeRelease.complete(null);
                ReadyTimerInstance.handlerStarted.get(3, java.util.concurrent.TimeUnit.SECONDS);
                // Host enters draining AFTER Ready while the first handler is running.
                controlled.markDraining();
                assertFalse(spot.closeRequested.toCompletableFuture().isDone());
                ReadyTimerInstance.handlerRelease.complete(null);
                assertTrue(
                        spot.closeRequested
                                .toCompletableFuture()
                                .get(3, java.util.concurrent.TimeUnit.SECONDS),
                        "Close queued before Ready must follow normal Close completion rules even"
                                + " when host drains after Ready");
                assertEquals(
                        new InstanceReply("first"),
                        first.get(3, java.util.concurrent.TimeUnit.SECONDS));
            } finally {
                ReadyTimerInstance.initializeRelease.complete(null);
                ReadyTimerInstance.handlerRelease.complete(null);
            }
        }
    }

    @Test
    void deadlineBeforeCommitSubmissionFailsAndSkipsCommit() throws Exception {
        runDeadlineRace(false);
    }

    @Test
    void deadlineAfterCommitSubmissionKeepsSpotOpenAndRunsJoinedMessages() throws Exception {
        runDeadlineRace(true);
    }

    private void runDeadlineRace(boolean expireAfterCommitSubmission) throws Exception {
        ReadyTimerInstance.initialized = new CompletableFuture<>();
        ReadyTimerInstance.initializeRelease = new CompletableFuture<>();
        ReadyTimerInstance.handlerStarted = new CompletableFuture<>();
        ReadyTimerInstance.handlerRelease = new CompletableFuture<>();
        ReadyTimerInstance.tickStarted = new CompletableFuture<>();
        ReadyTimerInstance.joinedEntered = new CompletableFuture<>();
        ReadyTimerInstance.handlerFails = false;
        ReadyTimerInstance.requestClose = false;
        var configured = controlledOptions();
        var options = configured.options();
        var locations = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locations);
        options.addRouteMesh("mesh")
                .listen("inproc://instance-deadline-race-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "ready-instance",
                        ReadyTimerInstance.class,
                        factory -> factory.disableRelocation());
        var nowMs = new java.util.concurrent.atomic.AtomicLong(1_000_000L);
        var clock =
                new java.time.Clock() {
                    @Override
                    public java.time.ZoneId getZone() {
                        return java.time.ZoneOffset.UTC;
                    }

                    @Override
                    public java.time.Clock withZone(java.time.ZoneId zone) {
                        return this;
                    }

                    @Override
                    public java.time.Instant instant() {
                        return java.time.Instant.ofEpochMilli(nowMs.get());
                    }

                    @Override
                    public long millis() {
                        return nowMs.get();
                    }
                };
        var original =
                new systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderLocationRepository(locations);
        var commitEntered = new CompletableFuture<Void>();
        var commitRelease = new CompletableFuture<Void>();
        var abortDone = new CompletableFuture<Void>();
        var commitCalls = new java.util.concurrent.atomic.AtomicInteger();
        var abortCalls = new java.util.concurrent.atomic.AtomicInteger();
        var repository =
                (systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                original.getClass().getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkLocationRepository.class
                                },
                                (proxy, method, arguments) -> {
                                    java.util.function.Supplier<CompletionStage<?>> invoke =
                                            () -> {
                                                try {
                                                    return (CompletionStage<?>)
                                                            method.invoke(original, arguments);
                                                } catch (
                                                        java.lang.reflect.InvocationTargetException
                                                                failure) {
                                                    return CompletableFuture.failedFuture(
                                                            failure.getCause());
                                                } catch (IllegalAccessException failure) {
                                                    return CompletableFuture.failedFuture(failure);
                                                }
                                            };
                                    if (method.getName().equals("commit")) {
                                        commitCalls.incrementAndGet();
                                        commitEntered.complete(null);
                                        return commitRelease.thenCompose(ignored -> invoke.get());
                                    }
                                    if (method.getName().equals("abort")) {
                                        abortCalls.incrementAndGet();
                                        return invoke.get()
                                                .whenComplete(
                                                        (v, e) -> abortDone.complete(null));
                                    }
                                    return invoke.get();
                                });
        var deadlineTasks = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        try (var controlled =
                new ControlledTimerRuntime(
                        options,
                        configured.serial(),
                        repository,
                        clock,
                        new CapturingDeadlineScheduler(deadlineTasks))) {
            String spotId = "ready-instance-" + UUID.randomUUID();
            long deadlineMs = nowMs.get() + 5_000L;
            var meshNode =
                    ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(controlled.host).get("mesh");
            var descriptor =
                    original.listMeshNodes("mesh", new systems.zlink.framework.locations.ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(3, java.util.concurrent.TimeUnit.SECONDS)
                            .items()
                            .get(0);
            var serializer = new systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer();
            java.util.function.BiFunction<String, Long, CompletableFuture<Throwable>> sendCold =
                    (label, dl) -> {
                        var failed = new CompletableFuture<Throwable>();
                        var header =
                                new systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                        new systems.zlink.framework.runtime.internal.service
                                                .ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                                descriptor.rid(),
                                                descriptor.lifecycleGeneration(),
                                                spotId,
                                                "mesh",
                                                "ready-instance",
                                                "1",
                                                dl),
                                        true,
                                        1,
                                        systems.zlink.contracts.core.RoutingId.from("source-" + label),
                                        null,
                                        false,
                                        1,
                                        System.nanoTime(),
                                        null);
                        var envHeader =
                                systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                                        .encodeHeaderBytes(
                                                new systems.zlink.framework.runtime.messaging
                                                        .ZLinkChannelEnvelope.Header(
                                                        systems.zlink.framework.runtime.messaging
                                                                .ZLinkChannelEnvelope.KIND_COMMAND,
                                                        "",
                                                        InstanceProbe.class.getSimpleName(),
                                                        "application/json",
                                                        null,
                                                        null,
                                                        null,
                                                        null,
                                                        null,
                                                        null,
                                                        java.util.Map.of(),
                                                        null,
                                                        null));
                        systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess
                                .enqueueRemoteInstanceSpot(
                                        meshNode,
                                        systems.zlink.contracts.core.RoutingId.from(
                                                "source-" + label),
                                        header,
                                        zlink.framework.service.v1.ServiceWireV1.MetadataFrame
                                                .getDefaultInstance(),
                                        java.util.List.of(
                                                systems.zlink.contracts.messaging.Message.from(
                                                        envHeader),
                                                serializer.serializeOwned(
                                                        new InstanceProbe(label))),
                                        "application/json",
                                        reply ->
                                                reply.forEach(
                                                        systems.zlink.contracts.messaging.Message
                                                                ::close),
                                        failed::complete);
                        return failed;
                    };
            var firstFailure = sendCold.apply("first", deadlineMs);
            try {
                var spot =
                        ReadyTimerInstance.initialized.get(
                                3, java.util.concurrent.TimeUnit.SECONDS);
                if (!expireAfterCommitSubmission) {
                    // Fire the activation deadline BEFORE store.commit is submitted.
                    var timeoutTask = deadlineTasks.poll(3, java.util.concurrent.TimeUnit.SECONDS);
                    assertNotNull(timeoutTask);
                    nowMs.set(deadlineMs + 100L);
                    timeoutTask.run();
                    ReadyTimerInstance.initializeRelease.complete(null);
                    commitRelease.complete(null);
                    Throwable cause =
                            firstFailure.get(3, java.util.concurrent.TimeUnit.SECONDS);
                    while (cause instanceof java.util.concurrent.CompletionException
                            || cause instanceof java.util.concurrent.ExecutionException) {
                        cause = cause.getCause();
                    }
                    assertEquals(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
                    abortDone.get(3, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(0, commitCalls.get(), "commit must not be submitted after deadline");
                    assertEquals(0, controlled.host.activeInstanceSpotCount());
                    return;
                }
                // Let store.commit be submitted, then fire deadline while commit is in flight.
                ReadyTimerInstance.initializeRelease.complete(null);
                commitEntered.get(3, java.util.concurrent.TimeUnit.SECONDS);
                var joinedFailure = sendCold.apply("joined", deadlineMs + 60_000L);
                var timeoutTask = deadlineTasks.poll(3, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(timeoutTask);
                nowMs.set(deadlineMs + 100L);
                timeoutTask.run();
                commitRelease.complete(null);
                ReadyTimerInstance.handlerStarted.get(3, java.util.concurrent.TimeUnit.SECONDS);
                ReadyTimerInstance.handlerRelease.complete(null);
                ReadyTimerInstance.joinedEntered.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertFalse(
                        firstFailure.isDone(),
                        "deadline after commit submission must not fail activation");
                assertFalse(
                        joinedFailure.isDone(),
                        "joined message must not fail when commit submission won");
                assertEquals(1, controlled.host.activeInstanceSpotCount());
                assertEquals(0, abortCalls.get());
                assertTrue(spot.entered.contains("first"));
                assertTrue(spot.entered.contains("joined"));
            } finally {
                ReadyTimerInstance.initializeRelease.complete(null);
                commitRelease.complete(null);
                ReadyTimerInstance.handlerRelease.complete(null);
            }
        }
    }

    public record InstanceProbe(String label) {
        public InstanceProbe() {
            this("first");
        }
    }

    public record InstanceReply(String value) {}

    public static final class ReadyTimerInstance
            implements systems.zlink.framework.spots.ZLinkInstanceSpot {
        static CompletableFuture<ReadyTimerInstance> initialized;
        static CompletableFuture<Void> initializeRelease;
        static CompletableFuture<Void> handlerStarted;
        static CompletableFuture<Void> handlerRelease;
        static CompletableFuture<Void> tickStarted;
        static CompletableFuture<Void> joinedEntered = new CompletableFuture<>();
        static boolean handlerFails;
        static boolean requestClose;
        final systems.zlink.framework.spots.ZLinkInstanceSpotContext context;
        CompletionStage<Boolean> closeRequested;
        int ticks;

        final java.util.List<String> entered = new java.util.concurrent.CopyOnWriteArrayList<>();
        final java.util.concurrent.atomic.AtomicInteger closingCalls =
                new java.util.concurrent.atomic.AtomicInteger();

        @Override
        public CompletionStage<Void> onClosing(
                systems.zlink.framework.spots.ZLinkSpotClosingContext closing) {
            closingCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        public ReadyTimerInstance(systems.zlink.framework.spots.ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public systems.zlink.framework.spots.ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(InstanceProbeHandler.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            var invalid = assertThrows(ZLinkFrameworkException.class, () -> context.close());
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, invalid.kind());
            return context.addTimer(
                            "instance-ready", Duration.ofNanos(1), InstanceTickHandler.class, null)
                    .thenCompose(
                            timer -> {
                                initialized.complete(this);
                                return initializeRelease;
                            });
        }
    }

    public static final class InstanceProbeHandler
            implements systems.zlink.framework.spots.ZLinkSpotRequestHandler<
                    ReadyTimerInstance, InstanceProbe, InstanceReply> {
        @Override
        public CompletionStage<InstanceReply> handle(
                ReadyTimerInstance spot, InstanceProbe request) {
            spot.entered.add(request.label());
            if ("joined".equals(request.label())) ReadyTimerInstance.joinedEntered.complete(null);
            ReadyTimerInstance.handlerStarted.complete(null);
            return ReadyTimerInstance.handlerRelease.thenCompose(
                    ignored ->
                            ReadyTimerInstance.handlerFails
                                    ? CompletableFuture.failedFuture(
                                            new IllegalStateException("first handler failed"))
                                    : CompletableFuture.completedFuture(
                                            new InstanceReply(request.label())));
        }
    }

    public static final class InstanceTickHandler {
        public CompletionStage<Void> handle(
                ReadyTimerInstance spot, systems.zlink.framework.spots.ZLinkTimerTick tick) {
            spot.ticks++;
            ReadyTimerInstance.tickStarted.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    enum PreparationOutcome {
        READY,
        REJECTED,
        FAILED
    }

    public static class ReadyTimerSpot implements ZLinkSpot<ZLinkActor> {
        private static CompletableFuture<ReadyTimerSpot> entered;
        private static CompletableFuture<systems.zlink.framework.spots.ZLinkSpotCreateResponse>
                creation;
        private static CompletableFuture<Void> initialization;
        private static boolean requestClose;
        private final ZLinkSpotContext context;
        final CompletableFuture<Void> ticked = new CompletableFuture<>();
        CompletionStage<Boolean> closeRequested;
        int ticks;

        public ReadyTimerSpot(ZLinkSpotContext context) {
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
        public CompletionStage<systems.zlink.framework.spots.ZLinkSpotCreateResponse> onCreate(
                systems.zlink.framework.messaging.ZLinkMessage request) {
            return context.addTimer("ready", Duration.ofNanos(1), ReadyTimerHandler.class, null)
                    .thenCompose(
                            timer -> {
                                entered.complete(this);
                                return creation;
                            });
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return initialization;
        }
    }

    public static final class ReadyTimerHandler {
        public CompletionStage<Void> handle(
                ReadyTimerSpot spot, systems.zlink.framework.spots.ZLinkTimerTick tick) {
            spot.ticks++;
            spot.ticked.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    private record ControlledOptions(DefaultZLinkFrameworkOptions options, DirectExecutor serial) {}

    private static ControlledOptions controlledOptions() {
        var serial = new DirectExecutor();
        var options =
                systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistrationTestAccess
                        .optionsWithSerialExecutor(serial);
        return new ControlledOptions(options, serial);
    }

    private static final class ControlledTimerRuntime implements AutoCloseable {
        final systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime framework;
        final ZLinkSpotRuntime host;
        final ZLinkSpotLifecycle lifecycle;
        final ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler;
        final DirectExecutor serial;

        ControlledTimerRuntime(DefaultZLinkFrameworkOptions options, DirectExecutor serial)
                throws Exception {
            this(options, serial, null);
        }

        ControlledTimerRuntime(
                DefaultZLinkFrameworkOptions options,
                DirectExecutor serial,
                systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository
                        locationStore)
                throws Exception {
            this(
                    options,
                    serial,
                    locationStore,
                    null,
                    new ZLinkRelocatedTimerRebindTest.ManualScheduler());
        }

        ControlledTimerRuntime(
                DefaultZLinkFrameworkOptions options,
                DirectExecutor serial,
                systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository
                        locationStore,
                java.time.Clock activationClock,
                ZLinkRelocatedTimerRebindTest.ManualScheduler scheduler)
                throws Exception {
            this.serial = serial;
            this.scheduler = scheduler;
            var construction =
                    new ZLinkFrameworkRuntimeTestAccess.Construction()
                            .spotTimerExecutor(scheduler)
                            .spotHandlerExecutor(serial)
                            .spotTimerStateLaneFactory(() -> new ZLinkStateLane(serial));
            if (locationStore != null) construction.spotLocationStore(locationStore);
            if (activationClock != null) construction.spotActivationClock(activationClock);
            framework =
                    ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                            options,
                            new systems.zlink.framework.runtime.binding
                                    .ZLinkJavaBackendAdapterFactory(),
                            systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                    .reflection(),
                            null,
                            construction);
            host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            framework);
            lifecycle = host.spotLifecycle();
        }

        void markDraining() {
            host.draining = true;
        }

        @Override
        public void close() throws Exception {
            try {
                framework.close();
            } finally {
                scheduler.close();
                serial.close();
            }
        }
    }

    private static final class CapturingDeadlineScheduler
            extends ZLinkRelocatedTimerRebindTest.ManualScheduler {
        private final java.util.concurrent.LinkedBlockingQueue<Runnable> deadlineTasks;

        CapturingDeadlineScheduler(
                java.util.concurrent.LinkedBlockingQueue<Runnable> deadlineTasks) {
            this.deadlineTasks = deadlineTasks;
        }

        @Override
        public java.util.concurrent.ScheduledFuture<?> schedule(
                Runnable command, long delay, java.util.concurrent.TimeUnit unit) {
            if (unit == java.util.concurrent.TimeUnit.MILLISECONDS) {
                var task = new java.util.concurrent.FutureTask<Void>(command, null);
                deadlineTasks.add(task);
                return new java.util.concurrent.ScheduledFuture<Void>() {
                    @Override
                    public long getDelay(java.util.concurrent.TimeUnit u) {
                        return u.convert(delay, unit);
                    }

                    @Override
                    public int compareTo(java.util.concurrent.Delayed other) {
                        return Long.compare(delay, other.getDelay(unit));
                    }

                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return task.cancel(mayInterruptIfRunning);
                    }

                    @Override
                    public boolean isCancelled() {
                        return task.isCancelled();
                    }

                    @Override
                    public boolean isDone() {
                        return task.isDone();
                    }

                    @Override
                    public Void get()
                            throws InterruptedException, java.util.concurrent.ExecutionException {
                        return task.get();
                    }

                    @Override
                    public Void get(long timeout, java.util.concurrent.TimeUnit u)
                            throws InterruptedException,
                                    java.util.concurrent.ExecutionException,
                                    java.util.concurrent.TimeoutException {
                        return task.get(timeout, u);
                    }
                };
            }
            return super.schedule(command, delay, unit);
        }
    }

    static final class DirectExecutor extends java.util.concurrent.AbstractExecutorService {
        private boolean shutdown;

        @Override
        public void execute(Runnable work) {
            work.run();
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public java.util.List<Runnable> shutdownNow() {
            shutdown = true;
            return java.util.List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, java.util.concurrent.TimeUnit unit) {
            return shutdown;
        }
    }

    @Test
    void configureAndInitializeShareTheRestoredRegistrationAndCursor() throws Exception {
        withRuntime(
                (lifecycle, envelope) -> {
                    var prepared =
                            lifecycle
                                    .prepareRelocationReserved(
                                            "mesh", RebindingSpot.class, "relocated", 1, envelope)
                                    .toCompletableFuture()
                                    .join();
                    try {
                        var spot = (RebindingSpot) lifecycle.preparedSpot(prepared);
                        var context = prepared.created().activation().context;
                        assertNotNull(spot.configured);
                        assertNotNull(spot.configuredNew);
                        assertRestored(envelope, context);
                        lifecycle.completeRelocationReady(prepared).toCompletableFuture().join();
                        assertSame(spot.configured, spot.initialized);
                        assertRestored(envelope, context);
                        assertFalse(spot.configured.isDisposed());
                        assertNotNull(spot.newTimer);
                        lifecycle.publishReservedTimers(prepared);
                        var replacement =
                                spot.context()
                                        .addTimer(
                                                "restored",
                                                Duration.ofDays(1),
                                                ZLinkRelocatedTimerRebindTest.TickHandler.class,
                                                null)
                                        .toCompletableFuture()
                                        .join();
                        assertNotSame(spot.configured, replacement);
                        var replaced =
                                ZLinkSpotTimerRelocationEnvelope.canonicalize(
                                                context.freezeTimerRelocationEnvelope())
                                        .stream()
                                        .filter(timer -> timer.name().equals("restored"))
                                        .findFirst()
                                        .orElseThrow();
                        assertEquals(0, replaced.lastCompletedDeliveryIndex());
                        assertEquals(0, replaced.lastCompletedScheduledIndex());
                        assertTrue(spot.configured.isDisposed());
                    } finally {
                        lifecycle.discardReserved(prepared).toCompletableFuture().join();
                    }
                });
    }

    @Test
    void configureMismatchFailsActivation() throws Exception {
        withRuntime(
                (lifecycle, envelope) -> {
                    var failure =
                            assertThrows(
                                    CompletionException.class,
                                    () ->
                                            lifecycle
                                                    .prepareRelocationReserved(
                                                            "mesh",
                                                            ConfigureMismatchSpot.class,
                                                            "bad-configure",
                                                            1,
                                                            envelope)
                                                    .toCompletableFuture()
                                                    .join());
                    assertEquals(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            assertInstanceOf(ZLinkFrameworkException.class, rootCause(failure))
                                    .kind());
                });
    }

    @Test
    void initializeMismatchReportsRegistrationFailureAndCompletesTargetPublication()
            throws Exception {
        var reported = new CompletableFuture<String>();
        var logger =
                java.util.logging.Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        var listener =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getMessage().contains("bad-initialize")
                                && record.getMessage().contains("error"))
                            reported.complete(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(listener);
        try {
            withRuntime(
                    (lifecycle, envelope) -> {
                        var prepared =
                                lifecycle
                                        .prepareRelocationReserved(
                                                "mesh",
                                                InitializeMismatchSpot.class,
                                                "bad-initialize",
                                                1,
                                                envelope)
                                        .toCompletableFuture()
                                        .join();
                        boolean published = false;
                        try {
                            var spot = (InitializeMismatchSpot) lifecycle.preparedSpot(prepared);
                            lifecycle
                                    .completeRelocationReady(prepared)
                                    .toCompletableFuture()
                                    .join();
                            var failure =
                                    assertThrows(
                                            CompletionException.class,
                                            () -> spot.registration.toCompletableFuture().join());
                            var original =
                                    assertInstanceOf(
                                            ZLinkFrameworkException.class, rootCause(failure));
                            assertEquals(
                                    ZLinkFrameworkErrorKind.INVALID_OPERATION, original.kind());
                            String diagnostic;
                            try {
                                diagnostic = reported.get(3, java.util.concurrent.TimeUnit.SECONDS);
                            } catch (Exception missing) {
                                throw new AssertionError(
                                        "initialization failure must be reported", missing);
                            }
                            assertTrue(diagnostic.contains(original.getMessage()));
                            var hold =
                                    lifecycle
                                            .beginReservedIngressHold(prepared)
                                            .toCompletableFuture()
                                            .join();
                            lifecycle
                                    .publishReserved(prepared, committed(prepared))
                                    .toCompletableFuture()
                                    .join();
                            published = true;
                            lifecycle.publishReservedTimers(prepared);
                            lifecycle
                                    .resumeReservedIngress(prepared, hold)
                                    .toCompletableFuture()
                                    .join();
                            assertNotNull(spot.configured);
                            assertFalse(spot.context().close().toCompletableFuture().join());
                        } finally {
                            if (published) lifecycle.retireClosed(prepared.created().activation());
                            lifecycle.discardReserved(prepared).toCompletableFuture().join();
                        }
                    });
        } finally {
            logger.removeHandler(listener);
        }
    }

    private static void assertRestored(byte[] envelope, DefaultSpotContext context) {
        var actual =
                ZLinkSpotTimerRelocationEnvelope.canonicalize(
                        context.freezeTimerRelocationEnvelope());
        assertEquals(
                ZLinkSpotTimerRelocationEnvelope.canonicalize(envelope).getFirst(),
                actual.stream()
                        .filter(timer -> timer.name().equals("restored"))
                        .findFirst()
                        .orElseThrow());
    }

    private static Throwable rootCause(Throwable failure) {
        while (failure.getCause() != null) failure = failure.getCause();
        return failure;
    }

    private static void withRuntime(Scenario scenario) throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var server =
                options.addRouteMesh("mesh")
                        .listen("inproc://timer-rebind-" + UUID.randomUUID())
                        .objects()
                        .server();
        server.addSpotFactory(
                "rebind", RebindingSpot.class, factory -> factory.disableRelocation());
        server.addSpotFactory(
                "bad-configure",
                ConfigureMismatchSpot.class,
                factory -> factory.disableRelocation());
        server.addSpotFactory(
                "bad-initialize",
                InitializeMismatchSpot.class,
                factory -> factory.disableRelocation());
        try (var framework = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            framework);
            scenario.run(
                    host.spotLifecycle(),
                    ZLinkSpotTimerRelocationEnvelope.encode(
                            ZLinkRelocatedTimerRebindTest.snapshot(false)));
        }
    }

    private interface Scenario {
        void run(ZLinkSpotLifecycle lifecycle, byte[] envelope);
    }

    public static class RebindingSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;
        ZLinkTimer configured;
        ZLinkTimer configuredNew;
        ZLinkTimer initialized;
        ZLinkTimer newTimer;

        public RebindingSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            configured =
                    context.addTimer(
                                    "restored",
                                    Duration.ofDays(2),
                                    ZLinkRelocatedTimerRebindTest.TickHandler.class,
                                    null)
                            .toCompletableFuture()
                            .join();
            configuredNew =
                    context.addTimer(
                                    "configured-new",
                                    Duration.ofDays(1),
                                    ZLinkRelocatedTimerRebindTest.TickHandler.class,
                                    null)
                            .toCompletableFuture()
                            .join();
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return context.addTimer(
                            "restored",
                            Duration.ofDays(3),
                            ZLinkRelocatedTimerRebindTest.TickHandler.class,
                            null)
                    .thenCompose(
                            timer -> {
                                initialized = timer;
                                return context.addTimer(
                                        "new",
                                        Duration.ofDays(1),
                                        ZLinkRelocatedTimerRebindTest.TickHandler.class,
                                        null);
                            })
                    .thenAccept(timer -> newTimer = timer);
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

    public static final class ConfigureMismatchSpot extends RebindingSpot {
        public ConfigureMismatchSpot(ZLinkSpotContext context) {
            super(context);
        }

        @Override
        public void configure() {
            context()
                    .addTimer(
                            "restored",
                            Duration.ofDays(2),
                            ZLinkRelocatedTimerRebindTest.OtherHandler.class,
                            null)
                    .toCompletableFuture()
                    .join();
        }
    }

    public static final class InitializeMismatchSpot extends RebindingSpot {
        CompletionStage<ZLinkTimer> registration;

        public InitializeMismatchSpot(ZLinkSpotContext context) {
            super(context);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            registration =
                    context()
                            .addTimer(
                                    "restored",
                                    Duration.ofDays(2),
                                    ZLinkRelocatedTimerRebindTest.OtherHandler.class,
                                    null);
            return registration.thenApply(ignored -> null);
        }
    }

    private static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot
            committed(ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        return systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess.committed(
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        prepared.spotId()),
                new systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken(
                        "owner", 1));
    }
}
