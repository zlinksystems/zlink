package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.*;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

final class InstanceSpotColdActivationTest {
    private static CompletableFuture<Void> entered;
    private static CompletableFuture<Void> release;
    private static CompletableFuture<Void> echoHandled;
    private static CompletableFuture<Void> echoRelease;
    private static AtomicInteger initialized;
    private static AtomicInteger handled;
    private static java.util.logging.FileHandler flowLog;

    @org.junit.jupiter.api.BeforeAll
    static void captureFlow() throws Exception {
        java.nio.file.Files.createDirectories(java.nio.file.Path.of("build"));
        flowLog = new java.util.logging.FileHandler("build/instance-cold-activation.flow");
        flowLog.setFormatter(new java.util.logging.SimpleFormatter());
        java.util.logging.Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer")
                .addHandler(flowLog);
    }

    @org.junit.jupiter.api.AfterAll
    static void closeFlow() {
        java.util.logging.Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer")
                .removeHandler(flowLog);
        flowLog.close();
    }

    @Test
    void requestDeadlineEndsFirstAuthorityRead() throws Exception {
        checkAuthorityReadDeadline(false);
    }

    @Test
    void requestDeadlineEndsCreatingAuthorityRead() throws Exception {
        checkAuthorityReadDeadline(true);
    }

    private void checkAuthorityReadDeadline(boolean creating) throws Exception {
        String spotId = "resolve-deadline-" + UUID.randomUUID();
        var store = new ZLinkInMemoryLocationStore();
        var gate = new AuthorityReadGate(store, spotId, creating);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        options.addRelocationStore(new InMemoryRelocationStore());
        options.addRouteMesh("cold-test")
                .listen("inproc://" + spotId)
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", Instance.class, factory -> factory.disableRelocation());
        initialized = new AtomicInteger();
        var backend =
                new InstanceActivationObserverBackend(
                        envelope -> gate.sideEffect.complete("activation"),
                        route -> gate.sideEffect.complete("route submission"));
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        backend,
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .spotLocationStore(gate.repository)
                                .spotOperationAuthorityStore(gate.repository))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            try (var payload = Message.from(new byte[] {'{', '}'})) {
                var producer = new CompletableFuture<CompletionStage<?>>();
                var resolver =
                        new SpotTransportAddressResolver() {
                            @Override
                            public CompletionStage<Optional<SpotTransportAddress>> resolve(
                                    String id) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }

                            @Override
                            public <T> CompletionStage<T> observeTerminal(
                                    String id, CompletionStage<T> stage) {
                                producer.complete(stage);
                                return SpotTransportAddressResolver.super.observeTerminal(
                                        id, stage);
                            }
                        };
                var request =
                        ZLinkSpotRuntimeTestAccess.requestInstanceSpot(
                                        runtime,
                                        spotId,
                                        "cold",
                                        "cold-test",
                                        payload,
                                        Optional.empty(),
                                        "application/json",
                                        Map.of(),
                                        Duration.ofMillis(250),
                                        null,
                                        resolver,
                                        new CompletableFuture<>())
                                .toCompletableFuture();
                var cancellation = gate.entered.get(2, TimeUnit.SECONDS);
                assertEquals(creating ? 2 : 1, gate.reads.get());
                if (creating) {
                    assertSame(gate.cancellations.get(0), gate.cancellations.get(1));
                }
                // The registry may finish its caller before the resolve-and-submit stage ends.
                var resolvingRequest = producer.get(2, TimeUnit.SECONDS).toCompletableFuture();
                assertDeadlineExceeded(resolvingRequest);
                assertDeadlineExceeded(request);
                assertTrue(cancellation.isCancellationRequested());
                assertFalse(gate.heldRead.isDone(), "The Store read must still be pending");
                assertTrue(gate.release());
                assertThrows(
                        TimeoutException.class,
                        () -> gate.sideEffect.get(100, TimeUnit.MILLISECONDS));
                assertEquals(0, initialized.get());
                assertEquals(creating ? 2 : 1, gate.reads.get());
            } finally {
                gate.release();
            }
        }
    }

    private static void assertDeadlineExceeded(CompletableFuture<?> request) {
        var failure =
                assertThrows(ExecutionException.class, () -> request.get(2, TimeUnit.SECONDS));
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    private static final class AuthorityReadGate {
        final CompletableFuture<ZLinkStoreCancellation> entered = new CompletableFuture<>();
        final CompletableFuture<ZLinkAuthorityReadResult> heldRead = new CompletableFuture<>();
        final CompletableFuture<String> sideEffect = new CompletableFuture<>();
        final AtomicInteger reads = new AtomicInteger();
        final java.util.List<ZLinkStoreCancellation> cancellations =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        final ZLinkLocationRepository repository;

        AuthorityReadGate(ZLinkInMemoryLocationStore store, String spotId, boolean creating) {
            var delegate = new ZLinkProviderLocationRepository(store);
            String authorityKey = ZLinkAuthorityKeyCodec.spot(spotId);
            int heldReadNumber = creating ? 2 : 1;
            repository =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("read")
                                                && authorityKey.equals(args[0])) {
                                            int readNumber = reads.incrementAndGet();
                                            cancellations.add((ZLinkStoreCancellation) args[1]);
                                            if (readNumber == heldReadNumber) {
                                                entered.complete((ZLinkStoreCancellation) args[1]);
                                                return heldRead;
                                            }
                                            if (creating && readNumber == 1) {
                                                return CompletableFuture.completedFuture(
                                                        creatingWithoutLiveHost(spotId));
                                            }
                                        }
                                        if (method.getName().equals("reserve")) {
                                            sideEffect.complete("reservation");
                                        }
                                        try {
                                            return method.invoke(delegate, args);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
        }

        boolean release() {
            return heldRead.complete(new ZLinkAuthorityMissing(Instant.now()));
        }

        private static ZLinkAuthoritySnapshot creatingWithoutLiveHost(String spotId) {
            var rid = RoutingId.from("unavailable-host");
            byte[] payload =
                    new ZLinkServiceAuthorityPayloadCodec()
                            .encodeInstance(
                                    ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                    "cold",
                                    spotId,
                                    "owner",
                                    1,
                                    "cold-test",
                                    rid,
                                    1);
            var allocation =
                    new ZLinkPlacementAllocation(
                            ZLinkPlacementAllocationState.PENDING,
                            ZLinkPlacementObjectKind.INSTANCE_SPOT,
                            "cold",
                            new ZLinkMeshNodeDescriptorKey("cold-test", rid),
                            1,
                            ZLinkPlacementCapacityBundle.spot(
                                    ZLinkPlacementObjectKind.INSTANCE_SPOT, "cold", 1));
            return authoritySnapshot(
                    "creating", payload, 1, 1, "owner", 1, allocation, Instant.now());
        }
    }

    @Test
    void initializationEndsAtActivationDeadline() throws Exception {
        checkActivationDeadline(DeadlinePhase.INITIALIZATION);
    }

    @Test
    void recoveryDeadlineBeforeInitializationIsTimedOut() throws Exception {
        checkActivationDeadline(DeadlinePhase.RECOVERY);
    }

    @Test
    void validatorDeadlineBeforeInitializationIsTimedOut() throws Exception {
        checkActivationDeadline(DeadlinePhase.VALIDATOR);
    }

    @Test
    void providerCancellationBeforeDeadlineIsNotActivationTimeout() throws Exception {
        checkActivationDeadline(DeadlinePhase.CALLER_CANCELLATION);
    }

    private enum DeadlinePhase {
        INITIALIZATION,
        RECOVERY,
        VALIDATOR,
        CALLER_CANCELLATION
    }

    private void checkActivationDeadline(DeadlinePhase phase) throws Exception {
        entered = new CompletableFuture<>();
        release = new CompletableFuture<>();
        initialized = new AtomicInteger();
        String spotId = "initialization-deadline-" + UUID.randomUUID();
        var store = new ActivationDeadlineStore(spotId, phase);
        var clock = new ActivationClock();
        var activationTimeout = Duration.ofMillis(200);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        options.addRelocationStore(new InMemoryRelocationStore());
        options.addRouteMesh("cold-test")
                .listen("inproc://init-deadline-" + UUID.randomUUID())
                .setDefaultRequestTimeout(activationTimeout)
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", WaitingInstance.class, factory -> factory.disableRelocation());
        try (var timer = new ActivationTimer(clock);
                var runtime =
                        ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                                options,
                                new InstanceActivationObserverBackend(
                                        envelope -> {
                                            store.envelope = envelope;
                                            store.validatorEntered.complete(envelope);
                                            if (store.phase == DeadlinePhase.VALIDATOR
                                                    || store.phase
                                                            == DeadlinePhase.CALLER_CANCELLATION) {
                                                store.resume.join();
                                            }
                                        }),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .spotActivationClock(clock)
                                        .spotTimerExecutor(timer))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            try (var flow =
                            new ActivationDropObservation(
                                    spotId, phase == DeadlinePhase.INITIALIZATION);
                    var probe =
                            systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                                    .install();
                    var sender = Executors.newVirtualThreadPerTaskExecutor()) {
                var submitted =
                        sender.submit(
                                () ->
                                        runtime.route()
                                                .sendToSpot(spotId, new Initial("first"))
                                                .instanceSpot("cold")
                                                .submit()
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                try {
                    var envelope =
                            phase == DeadlinePhase.RECOVERY
                                    ? store.recoveryEntered.get(5, TimeUnit.SECONDS)
                                    : store.validatorEntered.get(5, TimeUnit.SECONDS);
                    assertEquals(
                            clock.millis() + activationTimeout.toMillis(),
                            envelope.deadlineUnixMs());
                    if (phase == DeadlinePhase.INITIALIZATION) {
                        entered.get(5, TimeUnit.SECONDS);
                        var timeout = timer.scheduled.get(5, TimeUnit.SECONDS);
                        assertEquals(envelope.deadlineUnixMs(), timeout.deadlineUnixMs);
                        clock.advanceTo(envelope.deadlineUnixMs());
                        timer.execute(timeout);
                    } else if (phase != DeadlinePhase.CALLER_CANCELLATION) {
                        clock.advanceTo(envelope.deadlineUnixMs());
                    }
                    long terminalUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    store.resume.complete(null);
                    if (phase == DeadlinePhase.INITIALIZATION || phase == DeadlinePhase.RECOVERY) {
                        // The activation owner records this result before telemetry delivery.
                        while (probe.count("zlink.instance_spot.activations") == 0) {
                            assertTrue(
                                    System.nanoTime() < terminalUntil,
                                    "Activation owner must record its terminal outcome");
                            Thread.sleep(1);
                        }
                        assertEquals(
                                "timed_out",
                                probe.only("zlink.instance_spot.activations")
                                        .tags()
                                        .get("outcome"));
                    }
                    assertEquals(phase == DeadlinePhase.INITIALIZATION ? 1 : 0, initialized.get());
                    assertFalse(
                            release.isDone(),
                            "Initialization is not released before the terminal result");
                    if (phase != DeadlinePhase.INITIALIZATION) {
                        String event = flow.dropped.get(2, TimeUnit.SECONDS);
                        if (phase == DeadlinePhase.CALLER_CANCELLATION) {
                            // Provider-specific failure is a Store failure (provider SPI §6).
                            assertTrue(
                                    event.contains("error_type=ZLinkLocationStoreFailureException"),
                                    event);
                            assertFalse(event.contains("reason=activation_timeout"), event);
                        } else {
                            assertTrue(event.contains("reason=activation_timeout"), event);
                            assertTrue(event.contains("error_type=ZLinkFrameworkException"), event);
                        }
                    }
                } finally {
                    store.resume.complete(null);
                    flow.resume.complete(null);
                    release.complete(null);
                }
                submitted.get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static final class ActivationClock extends Clock {
        private final Clock initial;
        private final CompletableFuture<Instant> advanced;

        ActivationClock() {
            this(Clock.fixed(Instant.now(), ZoneOffset.UTC), new CompletableFuture<>());
        }

        private ActivationClock(Clock initial, CompletableFuture<Instant> advanced) {
            this.initial = initial;
            this.advanced = advanced;
        }

        @Override
        public ZoneId getZone() {
            return initial.getZone();
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new ActivationClock(initial.withZone(zone), advanced);
        }

        @Override
        public Instant instant() {
            return advanced.getNow(initial.instant());
        }

        void advanceTo(long deadlineUnixMs) {
            advanced.complete(Instant.ofEpochMilli(deadlineUnixMs));
        }
    }

    private static final class ActivationTimer extends ScheduledThreadPoolExecutor {
        private final ActivationClock clock;
        private final CompletableFuture<ActivationTimeout> scheduled = new CompletableFuture<>();

        ActivationTimer(ActivationClock clock) {
            super(1);
            this.clock = clock;
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            if (unit != TimeUnit.MILLISECONDS) {
                return super.schedule(command, delay, unit);
            }
            var timeout = new ActivationTimeout(command, clock, clock.millis() + delay);
            assertTrue(scheduled.complete(timeout), "Activation must schedule one timeout");
            return timeout;
        }
    }

    private static final class ActivationTimeout extends FutureTask<Void>
            implements ScheduledFuture<Void> {
        private final Clock clock;
        private final long deadlineUnixMs;

        ActivationTimeout(Runnable command, Clock clock, long deadlineUnixMs) {
            super(command, null);
            this.clock = clock;
            this.deadlineUnixMs = deadlineUnixMs;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(deadlineUnixMs - clock.millis(), TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            return Long.compare(
                    getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
        }
    }

    /** Holds recovery at the existing provider boundary. */
    private static final class ActivationDeadlineStore
            implements systems.zlink.framework.locationprovider.ZLinkLocationStore {
        private final ZLinkInMemoryLocationStore delegate = new ZLinkInMemoryLocationStore();
        private final String authorityKey;
        private final DeadlinePhase phase;
        private final java.util.concurrent.atomic.AtomicBoolean recoveryHeld =
                new java.util.concurrent.atomic.AtomicBoolean();
        private final CompletableFuture<ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope>
                validatorEntered = new CompletableFuture<>();
        private final CompletableFuture<ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope>
                recoveryEntered = new CompletableFuture<>();
        private final CompletableFuture<Void> resume = new CompletableFuture<>();
        private volatile ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope envelope;

        ActivationDeadlineStore(String spotId, DeadlinePhase phase) {
            authorityKey = "authority\0spot\0" + spotId;
            this.phase = phase;
        }

        public CompletionStage<systems.zlink.framework.locationprovider.ZLinkStoreReadResult> read(
                systems.zlink.framework.locationprovider.ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (phase == DeadlinePhase.CALLER_CANCELLATION
                    && envelope != null
                    && key.value().equals(authorityKey)) {
                assertFalse(
                        cancellation.isCancellationRequested(),
                        "Caller cancellation must precede the activation deadline");
                throw new CancellationException("caller cancelled before activation deadline");
            }
            // An expired read throws synchronously in the real in-memory provider.
            return delegate.read(key, cancellation);
        }

        public CompletionStage<systems.zlink.framework.locationprovider.ZLinkStoreWriteResult>
                write(
                        systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest request,
                        systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                cancellation) {
            return delegate.write(request, cancellation);
        }

        public CompletionStage<systems.zlink.framework.locationprovider.ZLinkStoreScanResult> scan(
                systems.zlink.framework.locationprovider.ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var result = delegate.scan(request, cancellation);
            if (phase == DeadlinePhase.RECOVERY
                    && envelope != null
                    && request.prefix().equals("mesh-node\0cold-test\0")
                    && recoveryHeld.compareAndSet(false, true)) {
                return result.thenCompose(
                        page -> {
                            recoveryEntered.complete(envelope);
                            return resume.thenApply(ignored -> page);
                        });
            }
            return result;
        }
    }

    private static final class ActivationDropObservation implements AutoCloseable {
        private final CompletableFuture<String> dropped = new CompletableFuture<>();
        private final CompletableFuture<Void> resume = new CompletableFuture<>();
        private final java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        private final java.util.logging.Handler listener;

        ActivationDropObservation(String spotId, boolean holdDelivery) {
            listener =
                    new java.util.logging.Handler() {
                        public void publish(java.util.logging.LogRecord record) {
                            if (record.getMessage().contains(spotId)
                                    && record.getMessage().contains("phase=dropped")) {
                                if (holdDelivery) resume.join();
                                dropped.complete(record.getMessage());
                            }
                        }

                        public void flush() {}

                        public void close() {}
                    };
            logger.addHandler(listener);
        }

        public void close() {
            resume.complete(null);
            logger.removeHandler(listener);
        }
    }

    public static final class WaitingInstance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public WaitingInstance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }

        public CompletionStage<Void> onInitialize() {
            initialized.incrementAndGet();
            entered.complete(null);
            return release;
        }
    }

    @Test
    void remoteTargetCreatesAndRepliesWhileSourceNeverReserves() throws Exception {
        checkRemoteRequest(false);
    }

    @Test
    void remoteInstanceRequestKeepsOneSourceEntryThroughReply() throws Exception {
        checkRemoteRequest(true);
    }

    @SuppressWarnings("unchecked")
    private void checkRemoteRequest(boolean checkSourceEntries) throws Exception {
        initialized = new AtomicInteger();
        echoHandled = new CompletableFuture<>();
        echoRelease = new CompletableFuture<>();
        var store = new ZLinkInMemoryLocationStore();
        var recovery = new InMemoryRelocationStore();
        var targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions.configureLocations().setPollingInterval(Duration.ofMillis(20));
        targetOptions
                .configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        targetOptions.addLocationStore(store);
        targetOptions.addRelocationStore(recovery);
        targetOptions
                .addRouteMesh("cold-test")
                .listen("tcp://127.0.0.1:0")
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", Instance.class, factory -> factory.disableRelocation());
        var sourceOptions = new DefaultZLinkFrameworkOptions();
        sourceOptions.configureLocations().setPollingInterval(Duration.ofMillis(20));
        sourceOptions.configureInboundDispatch().setMaxQueuedApplicationJobs(1);
        sourceOptions
                .configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        sourceOptions.addLocationStore(store);
        sourceOptions.addRelocationStore(recovery);
        sourceOptions.addRouteMesh("cold-test").listen("tcp://127.0.0.1:0").objects().client();
        var sourceRepository = new ZLinkProviderLocationRepository(store);
        var observer =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("reserve"))
                                        throw new AssertionError(
                                                "source must not reserve a Missing Instance");
                                    try {
                                        return method.invoke(sourceRepository, arguments);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        try (var target = ZLinkFrameworkRuntimeTestAccess.start(targetOptions);
                var source =
                        ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                                sourceOptions,
                                new ZLinkJavaBackendAdapterFactory(),
                                systems.zlink.framework.runtime.internal.handlers
                                        .ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .spotLocationStore(observer))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(target)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(source)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var sourceHost =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            source);
            var nodes = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(sourceHost);
            var node = nodes.get("cold-test");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (node.peers().stream()
                    .noneMatch(
                            peer ->
                                    peer.state()
                                            == systems.zlink.framework.runtime.internal.binding.spot
                                                    .MeshPeerState.ADMITTED)) {
                assertTrue(
                        System.nanoTime() < until,
                        "source and target must complete their existing peer handshake");
                Thread.sleep(10);
            }
            var applicationJobQueue = sourceOptions.registration().applicationJobQueue();
            try {
                var reply =
                        source.route()
                                .requestToSpot("remote-" + UUID.randomUUID(), new Echo("remote"))
                                .instanceSpot("cold")
                                .timeout(Duration.ofSeconds(5))
                                .submit(Echo.class)
                                .toCompletableFuture();
                echoHandled.get(4, TimeUnit.SECONDS);
                var sourceOperations =
                        ZLinkFrameworkRuntimeTestAccess.channels(source).spotRequestOperations();
                var meshOperations = ZLinkJavaRawMeshNodeTestAccess.operationRegistry(node);
                if (checkSourceEntries) {
                    assertEquals(1, sourceOperations.pendingCount());
                    assertEquals(0, meshOperations.pendingCount());
                }
                try (var permit =
                        applicationJobQueue
                                .acquire(
                                        systems.zlink.framework.runtime.internal.dispatch
                                                .ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)) {
                    // One queued job at the job memory limit stops the source from receiving.
                    permit.setPayloadBytes(applicationJobQueue.jobMemoryLimitBytes());
                    permit.queued();
                    assertEquals(
                            1, applicationJobQueue.snapshot().effectiveMaxQueuedApplicationJobs());
                    assertEquals(1, applicationJobQueue.snapshot().permitsInUse());
                    echoRelease.complete(null);
                    assertEquals(new Echo("remote"), reply.get(1, TimeUnit.SECONDS));
                    assertEquals(1, applicationJobQueue.snapshot().permitsInUse());
                }
                assertEquals(1, initialized.get());
                if (checkSourceEntries) {
                    assertEquals(0, sourceOperations.pendingCount());
                    assertEquals(0, meshOperations.pendingCount());
                }
            } finally {
                echoRelease.complete(null);
            }
        }
    }

    @Test
    void targetCreatesFromDurableEnvelopeAndRetainsRootUntilFirstHandlerCompletes()
            throws Exception {
        handled = new AtomicInteger();
        entered = new CompletableFuture<>();
        release = new CompletableFuture<>();
        initialized = new AtomicInteger();
        var store = new ZLinkInMemoryLocationStore();
        var recovery = new InMemoryRelocationStore();
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        options.addRelocationStore(recovery);
        options.addRouteMesh("cold-test")
                .listen("inproc://cold-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", Instance.class, factory -> factory.disableRelocation());
        String spotId = "cold-" + UUID.randomUUID();
        String rootReference;
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            runtime.route()
                    .sendToSpot(spotId, new Initial("first"))
                    .instanceSpot("cold")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            try {
                entered.get(5, TimeUnit.SECONDS);
                var repository = new ZLinkProviderLocationRepository(store);
                var snapshot =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                repository
                                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
                var authority =
                        new ZLinkServiceAuthorityPayloadCodec()
                                .decode(snapshot.payload())
                                .orElseThrow();
                var pointer = authority.activationRecoveryState().orElseThrow();
                rootReference = pointer.reference();
                assertEquals(1, pointer.inboxSequence());
                assertEquals(0, pointer.replayCursor());
                var found =
                        assertInstanceOf(
                                ZLinkRelocationFound.class,
                                recovery.get(pointer.reference(), () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
                var envelope = new ZLinkInstanceActivationRecoveryCodec().decode(found.payload());
                assertEquals(spotId, envelope.targetSpotId());
                assertTrue(envelope.operationHigh() != 0 || envelope.operationLow() != 0);
                assertTrue(envelope.deadlineUnixMs() > 0);
                assertEquals(1, initialized.get());
                assertEquals(
                        1,
                        handled.get(),
                        "the first record must execute once while its handler is pending");
            } finally {
                release.complete(null);
            }
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            ZLinkAuthoritySnapshot after;
            do {
                after =
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                new ZLinkProviderLocationRepository(store)
                                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
                if (new ZLinkServiceAuthorityPayloadCodec()
                        .decode(after.payload())
                        .orElseThrow()
                        .activationRecoveryState()
                        .isEmpty()) break;
                assertTrue(
                        System.nanoTime() < until,
                        "handler completion must release the recovery pointer");
                Thread.sleep(10);
            } while (true);
            assertTrue(
                    new ZLinkServiceAuthorityPayloadCodec()
                            .decode(after.payload())
                            .orElseThrow()
                            .activationRecoveryState()
                            .isEmpty());
            assertEquals(1, handled.get());
            while (recovery.get(rootReference, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                    instanceof ZLinkRelocationFound) {
                assertTrue(
                        System.nanoTime() < until,
                        "pointer release must delete the activation root");
                Thread.sleep(10);
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void readyLocalRequestSurvivesRecoveryRootDeletionAfterAuthorityRead() throws Exception {
        initialized = new AtomicInteger();
        echoHandled = new CompletableFuture<>();
        echoRelease = new CompletableFuture<>();
        var recovery = new InMemoryRelocationStore();
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        var locationStore = new ZLinkInMemoryLocationStore();
        options.addLocationStore(locationStore);
        options.addRelocationStore(recovery);
        options.addRouteMesh("cold-test")
                .listen("inproc://ready-race-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", Instance.class, factory -> factory.disableRelocation());
        var captured = new CompletableFuture<ZLinkAuthoritySnapshot>();
        var returnRead = new CompletableFuture<Void>();
        String spotId = "ready-race-" + UUID.randomUUID();
        var original = new ZLinkProviderLocationRepository(locationStore);
        var hold = new java.util.concurrent.atomic.AtomicBoolean(false);
        var observer =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    Object result;
                                    try {
                                        result = method.invoke(original, arguments);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                    if (method.getName().equals("read")
                                            && arguments[0].equals(
                                                    ZLinkAuthorityKeyCodec.spot(spotId))
                                            && hold.compareAndSet(true, false)) {
                                        return ((CompletionStage<ZLinkAuthorityReadResult>) result)
                                                .thenCompose(
                                                        read -> {
                                                            captured.complete(
                                                                    assertInstanceOf(
                                                                            ZLinkAuthoritySnapshot
                                                                                    .class,
                                                                            read));
                                                            return returnRead.thenApply(
                                                                    ignored -> read);
                                                        });
                                    }
                                    return result;
                                });
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .spotOperationAuthorityStore(observer)
                                .spotLocationStore(observer))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var first =
                    runtime.route()
                            .requestToSpot(spotId, new Echo("first"))
                            .instanceSpot("cold")
                            .timeout(Duration.ofSeconds(5))
                            .submit(Echo.class)
                            .toCompletableFuture();
            echoHandled.get(5, TimeUnit.SECONDS);
            var host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            original.read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            var pointer =
                    new ZLinkServiceAuthorityPayloadCodec()
                            .decode(snapshot.payload())
                            .orElseThrow()
                            .activationRecoveryState()
                            .orElseThrow();
            var root =
                    assertInstanceOf(
                            ZLinkRelocationFound.class,
                            recovery.get(pointer.reference(), () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            var envelope = new ZLinkInstanceActivationRecoveryCodec().decode(root.payload());
            hold.set(true);
            var nodes = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(host);
            var node = nodes.get("cold-test");
            var parts =
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                            .decodeFrameworkMultipart(
                                    ZLinkRouteMeshApplicationWire.application(
                                            envelope.payloadDescriptor(),
                                            envelope.payload().asReadOnlyByteBuffer()));
            try {
                var second =
                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                        node,
                                        new systems.zlink.framework.runtime.internal.service
                                                .ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                                envelope.targetNodeRid(),
                                                envelope.targetNodeGeneration(),
                                                spotId,
                                                "cold-test",
                                                "cold",
                                                envelope.descriptorVersion(),
                                                envelope.deadlineUnixMs()),
                                        "cold",
                                        null,
                                        envelope.metadata(),
                                        parts,
                                        Duration.ofSeconds(5),
                                        null)
                                .toCompletableFuture();
                var held = captured.get(5, TimeUnit.SECONDS);
                assertTrue(
                        new ZLinkServiceAuthorityPayloadCodec()
                                .decode(held.payload())
                                .orElseThrow()
                                .activationRecoveryState()
                                .isPresent());
                echoRelease.complete(null);
                assertEquals(new Echo("first"), first.get(5, TimeUnit.SECONDS));
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (recovery.get(pointer.reference(), () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                        instanceof ZLinkRelocationFound) {
                    assertTrue(
                            System.nanoTime() < until,
                            "first terminal must delete the recovery root");
                    Thread.sleep(10);
                }
                returnRead.complete(null);
                var replies = second.get(5, TimeUnit.SECONDS);
                try {
                    assertEquals("{\"value\":\"first\"}", replies.getLast().toUtf8String());
                } finally {
                    replies.forEach(systems.zlink.contracts.messaging.Message::close);
                }
                assertEquals(1, initialized.get());
            } finally {
                echoRelease.complete(null);
                returnRead.complete(null);
                parts.forEach(systems.zlink.contracts.messaging.Message::close);
            }
        }
    }

    public record Initial(String value) {}

    public record Echo(String value) {}

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addPacket(InitialHandler.class);
            context.handlers().addPacket(EchoHandler.class);
        }

        public CompletionStage<Void> onInitialize() {
            initialized.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class InitialHandler implements ZLinkSpotPacketHandler<Instance, Initial> {
        public CompletionStage<Void> handle(Instance spot, Initial request) {
            assertEquals("first", request.value());
            handled.incrementAndGet();
            entered.complete(null);
            return release;
        }
    }

    public static final class EchoHandler implements ZLinkSpotRequestHandler<Instance, Echo, Echo> {
        public CompletionStage<Echo> handle(Instance spot, Echo request) {
            echoHandled.complete(null);
            return echoRelease.thenApply(ignored -> request);
        }
    }
}
