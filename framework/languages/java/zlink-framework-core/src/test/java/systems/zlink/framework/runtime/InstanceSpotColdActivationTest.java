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
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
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
    private static final AtomicInteger constructed = new AtomicInteger();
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
        var store = new ZLinkInMemoryLocationRepository();
        var gate = new AuthorityReadGate(store, spotId, creating);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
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
                                .hostLocationStore(gate.repository)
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

        AuthorityReadGate(ZLinkInMemoryLocationRepository store, String spotId, boolean creating) {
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
            return withoutLiveHost(spotId, false);
        }

        private static ZLinkAuthoritySnapshot withoutLiveHost(String spotId, boolean active) {
            var rid = RoutingId.from("unavailable-host");
            byte[] payload =
                    new ZLinkServiceAuthorityPayloadCodec()
                            .encodeInstance(
                                    active
                                            ? ZLinkServiceAuthorityPayloadCodec.State.READY
                                            : ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                    "cold",
                                    spotId,
                                    "owner",
                                    1,
                                    "cold-test",
                                    rid,
                                    1);
            var allocation =
                    new ZLinkPlacementAllocation(
                            active
                                    ? ZLinkPlacementAllocationState.ACTIVE
                                    : ZLinkPlacementAllocationState.PENDING,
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
    void placementDeadlineBeforeInitializationIsTimedOut() throws Exception {
        checkActivationDeadline(DeadlinePhase.PLACEMENT);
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
        PLACEMENT,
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
                            phase == DeadlinePhase.PLACEMENT
                                    ? store.placementEntered.get(5, TimeUnit.SECONDS)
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
                    if (phase == DeadlinePhase.INITIALIZATION || phase == DeadlinePhase.PLACEMENT) {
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

    /** Holds placement at the descriptor scan. */
    private static final class ActivationDeadlineStore
            implements systems.zlink.framework.locationprovider.ZLinkLocationStore {
        private final ZLinkInMemoryLocationRepository delegate =
                new ZLinkInMemoryLocationRepository();
        private final String authorityKey;
        private final DeadlinePhase phase;
        private final java.util.concurrent.atomic.AtomicBoolean placementHeld =
                new java.util.concurrent.atomic.AtomicBoolean();
        private final CompletableFuture<ZLinkInstanceActivationRequest> validatorEntered =
                new CompletableFuture<>();
        private final CompletableFuture<ZLinkInstanceActivationRequest> placementEntered =
                new CompletableFuture<>();
        private final CompletableFuture<Void> resume = new CompletableFuture<>();
        private volatile ZLinkInstanceActivationRequest envelope;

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
            if (phase == DeadlinePhase.PLACEMENT
                    && envelope != null
                    && request.prefix().equals("mesh-node\0cold-test\0")
                    && placementHeld.compareAndSet(false, true)) {
                return result.thenCompose(
                        page -> {
                            placementEntered.complete(envelope);
                            return resume.thenApply(ignored -> page);
                        });
            }
            return result;
        }
    }

    private static final class ActivationDropObservation implements AutoCloseable {
        private final AtomicInteger count = new AtomicInteger();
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
                                count.incrementAndGet();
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
        checkRemoteRequest(RemoteCase.COLD);
    }

    @Test
    void remoteInstanceRequestKeepsOneSourceEntryThroughReply() throws Exception {
        checkRemoteRequest(RemoteCase.PENDING);
    }

    @Test
    void readyAuthoritySettlementCompletesWithTheStoreError() throws Exception {
        checkRemoteRequest(RemoteCase.RELEASE_ERROR);
    }

    @Test
    void aChannelErrorEndsTheFirstRequestWithoutNewPlacement() throws Exception {
        checkRemoteRequest(RemoteCase.CHANNEL_ERROR);
    }

    @Test
    void authorityReadFailureAfterRefusalEndsTheRequest() throws Exception {
        checkRemoteRequest(RemoteCase.FAILED_REFRESH);
    }

    @Test
    void aTargetThatIsFullAfterSelectionRunsNoFactory() throws Exception {
        checkRemoteRequest(RemoteCase.FULL);
    }

    @Test
    void pausedOwnerStopsTheFirstRequestBeforeReserve() throws Exception {
        checkRemoteRequest(RemoteCase.PAUSED);
    }

    @Test
    void ownerClosesWhileReadingMissingAuthority() throws Exception {
        checkRemoteRequest(RemoteCase.PAUSED_DURING_READ);
    }

    private enum RemoteCase {
        PAUSED_DURING_READ,
        PAUSED,
        COLD,
        PENDING,
        FULL,
        RELEASE_ERROR,
        CHANNEL_ERROR,
        FAILED_REFRESH
    }

    @SuppressWarnings("unchecked")
    private void checkRemoteRequest(RemoteCase scenario) throws Exception {
        boolean checkSourceEntries = scenario == RemoteCase.PENDING;
        boolean refuse = scenario == RemoteCase.FULL || scenario == RemoteCase.FAILED_REFRESH;
        initialized = new AtomicInteger();
        echoHandled = new CompletableFuture<>();
        echoRelease = new CompletableFuture<>();
        var store = new ZLinkInMemoryLocationRepository();
        var targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions.configureLocations().setPollingInterval(Duration.ofMillis(20));
        targetOptions
                .configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        targetOptions.addLocationStore(store);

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

        sourceOptions.addRouteMesh("cold-test").listen("tcp://127.0.0.1:0").objects().client();
        var sourceRepository = new ZLinkProviderLocationRepository(store);
        var id = "remote-" + UUID.randomUUID();
        var key = ZLinkAuthorityKeyCodec.spot(id);
        boolean channelError =
                scenario == RemoteCase.CHANNEL_ERROR || scenario == RemoteCase.RELEASE_ERROR;
        var releases = new AtomicInteger();
        var refreshed = new AtomicInteger();
        var refused = new AtomicInteger();
        var reads = new AtomicInteger();
        var duringRead = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        boolean paused = scenario == RemoteCase.PAUSED || scenario == RemoteCase.PAUSED_DURING_READ;
        var targetRepository =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("read") && key.equals(args[0])) {
                                        reads.incrementAndGet();
                                        if (scenario == RemoteCase.RELEASE_ERROR)
                                            return CompletableFuture.completedFuture(
                                                    AuthorityReadGate.withoutLiveHost(id, true));
                                        if (scenario == RemoteCase.CHANNEL_ERROR)
                                            return CompletableFuture.failedFuture(
                                                    new ZLinkFrameworkException(
                                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                            "store unavailable"));
                                        var pause = duringRead.getAndSet(null);
                                        if (pause != null) pause.run();
                                    }
                                    if (method.getName().equals("releaseEndedReservation")
                                            && key.equals(args[0])) {
                                        releases.incrementAndGet();
                                        return CompletableFuture.failedFuture(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                        "store unavailable"));
                                    }
                                    if (method.getName().equals("reserve")) {
                                        refused.incrementAndGet();
                                        return CompletableFuture.completedFuture(
                                                new ZLinkPlacementCapacityExhausted());
                                    }
                                    try {
                                        return method.invoke(sourceRepository, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var observer =
                (ZLinkLocationRepository)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("read")
                                            && key.equals(arguments[0])
                                            && reads.get() > 0) refreshed.incrementAndGet();
                                    if (method.getName().equals("read")
                                            && key.equals(arguments[0])
                                            && scenario == RemoteCase.FAILED_REFRESH
                                            && refused.get() > 0)
                                        return CompletableFuture.failedFuture(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                        "authority refresh failed"));
                                    if (method.getName().equals("reserve"))
                                        throw new AssertionError(
                                                "source must not reserve a Missing Instance");
                                    try {
                                        return method.invoke(sourceRepository, arguments);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        try (var target =
                        refuse || paused || channelError
                                ? ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                                        targetOptions,
                                        new ZLinkJavaBackendAdapterFactory(),
                                        ZLinkHandlerActivator.reflection(),
                                        null,
                                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                                .hostLocationStore(targetRepository))
                                : ZLinkFrameworkRuntimeTestAccess.start(targetOptions);
                var source =
                        ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                                sourceOptions,
                                new ZLinkJavaBackendAdapterFactory(),
                                systems.zlink.framework.runtime.internal.handlers
                                        .ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .hostLocationStore(observer))) {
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
            int beforeRequest = constructed.get();
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(target);
            if (scenario == RemoteCase.PAUSED)
                ZLinkLocationRuntimeTestAccess.pauseBeforePublication(locations);
            if (scenario == RemoteCase.PAUSED_DURING_READ)
                duringRead.set(
                        () -> ZLinkLocationRuntimeTestAccess.pauseBeforePublication(locations));
            var applicationJobQueue = sourceOptions.registration().applicationJobQueue();
            try {
                var reply =
                        source.route()
                                .requestToSpot(id, new Echo("remote"))
                                .instanceSpot("cold")
                                .timeout(Duration.ofSeconds(5))
                                .submit(Echo.class)
                                .toCompletableFuture();
                if (channelError) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class, () -> reply.get(5, TimeUnit.SECONDS));
                    var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
                    assertEquals(1, reads.get());
                    assertEquals(scenario == RemoteCase.RELEASE_ERROR ? 1 : 0, releases.get());
                    assertEquals(0, refreshed.get());
                    assertEquals(0, refused.get());
                    assertEquals(0, initialized.get());
                    return;
                }
                if (paused) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class, () -> reply.get(5, TimeUnit.SECONDS));
                    var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                    assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, error.kind());
                    try (var flow = new ActivationDropObservation(id, false)) {
                        source.route()
                                .sendToSpot(id, new Initial("first"))
                                .instanceSpot("cold")
                                .submit()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                        assertTrue(
                                flow.dropped.get(5, TimeUnit.SECONDS).contains("reason=shutdown"));
                        assertEquals(1, flow.count.get());
                    }
                    assertEquals(scenario == RemoteCase.PAUSED ? 0 : 1, reads.get());
                    assertEquals(beforeRequest, constructed.get());
                    assertEquals(0, refused.get());
                    assertEquals(0, initialized.get());
                    return;
                }
                if (refuse) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class, () -> reply.get(5, TimeUnit.SECONDS));
                    var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
                    if (scenario == RemoteCase.FAILED_REFRESH)
                        assertEquals("authority refresh failed", error.getMessage());
                    assertEquals(1, refused.get());
                    assertEquals(0, initialized.get());
                    return;
                }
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
    void firstRequestReturnsTheHandlerFailureOnce() throws Exception {
        handled = new AtomicInteger();
        initialized = new AtomicInteger();
        var store = new ZLinkInMemoryLocationRepository();
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        options.addRouteMesh("cold-test")
                .listen("inproc://cold-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", Instance.class, factory -> factory.disableRelocation());
        String spotId = "cold-" + UUID.randomUUID();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            for (int attempt = 1; attempt <= 2; attempt++) {
                // The first request initializes the room. The next one addresses its Ready owner.
                var reply =
                        runtime.route()
                                .requestToSpot(spotId, new Echo("closed"))
                                .instanceSpot("cold")
                                .timeout(Duration.ofSeconds(5))
                                .submit(Echo.class)
                                .toCompletableFuture();
                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> reply.get(6, TimeUnit.SECONDS));
                var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
                assertEquals("room closed", error.getMessage());
                assertEquals(attempt, handled.get());
                assertEquals(1, initialized.get());
            }

            var initialization =
                    runtime.route()
                            .requestToSpot("refuse-init-" + UUID.randomUUID(), new Echo("closed"))
                            .instanceSpot("cold")
                            .timeout(Duration.ofSeconds(5))
                            .submit(Echo.class)
                            .toCompletableFuture();
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> initialization.get(6, TimeUnit.SECONDS));
            var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
            assertEquals("initialization refused", error.getMessage());
            assertEquals(2, initialized.get());
            assertEquals(2, handled.get());
        }
    }

    @Test
    void firstMessageRunsOnceAndLeavesNoPendingCreation() throws Exception {
        handled = new AtomicInteger();
        entered = new CompletableFuture<>();
        release = new CompletableFuture<>();
        initialized = new AtomicInteger();
        var store = new ZLinkInMemoryLocationRepository();
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        options.addRouteMesh("cold-test")
                .listen("inproc://cold-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "cold", Instance.class, factory -> factory.disableRelocation());
        String spotId = "cold-" + UUID.randomUUID();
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
                assertEquals(ZLinkServiceAuthorityPayloadCodec.State.READY, authority.state());
                assertTrue(snapshot.pendingCreation().isEmpty());
                assertArrayEquals(
                        new byte[5],
                        java.util.Arrays.copyOfRange(
                                snapshot.payload(),
                                snapshot.payload().length - 9,
                                snapshot.payload().length - 4));
                assertEquals(1, initialized.get());
                assertEquals(1, handled.get(), "the first record must execute exactly once");
            } finally {
                release.complete(null);
            }
        }
    }

    public record Initial(String value) {}

    public record Echo(String value) {}

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            constructed.incrementAndGet();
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
            if (context.spotId().startsWith("refuse-init-"))
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, "initialization refused");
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
            if ("closed".equals(request.value())) {
                handled.incrementAndGet();
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, "room closed");
            }
            echoHandled.complete(null);
            return echoRelease.thenApply(ignored -> request);
        }
    }
}
