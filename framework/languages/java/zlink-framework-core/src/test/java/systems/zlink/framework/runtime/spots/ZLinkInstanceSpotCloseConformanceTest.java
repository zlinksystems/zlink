package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE;

import com.fasterxml.jackson.databind.JsonNode;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaReadyRouteTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.*;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkInstanceSpotCloseConformanceTest {
    private static final String MESH = "close-instance-mesh";
    private static final String TYPE = "close-instance";
    private static final String RELOCATION_HOLD_TYPE = "close-relocation-hold";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration UNEXECUTED_TIMER_PERIOD = WAIT.multipliedBy(4);
    private static final String UNEXECUTED_TIMER_NAME = "close-unexecuted-timer";
    private static final String FLOW_LOGGER =
            "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer";
    static final Set<String> BRANCHES =
            Set.of(
                    "reincarnate-pending-intent",
                    "release-without-pending-intent",
                    "release-during-host-drain-or-relocation",
                    "reincarnate-initialization-fails",
                    "closing-message-without-intent",
                    "intent-after-release-decision-refused-before-admission");
    private static Observation current;

    @Test
    void instancePopulationIsOneAfterCreationAndZeroAfterRelease() throws Exception {
        String spotId = "java-instance-metric-" + UUID.randomUUID();
        Observation observation = new Observation(false, false);
        observation.closingRelease.complete(null);
        current = observation;
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(new ObservedStore(spotId, observation));
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());
        var tags = Map.of("mesh_name", MESH, "spot_kind", "instance");
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            try (var runtime =
                    ZLinkFrameworkRuntimeTestAccess.start(options, new CapturingBackend())) {
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
                runtime.route()
                        .requestToSpot(spotId, new InitialProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .timeout(WAIT)
                        .submit(Reply.class)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertEquals(1, metrics.observable("zlink.spot.count", tags));
                runtime.route()
                        .sendToSpot(spotId, new CloseProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertTrue(observation.closeResult.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals(0, metrics.observable("zlink.spot.count", tags));
            }
            assertEquals(0, metrics.observable("zlink.spot.count", tags));
        }
    }

    @Test
    void readyCommitAppliesBesideSharedCapacityChangeWithoutReinitializing() throws Exception {
        String spotId = "java-instance-ready-conflict-" + UUID.randomUUID();
        Observation observation = new Observation(false, false);
        observation.closingRelease.complete(null);
        current = observation;
        ObservedStore store = new ObservedStore(spotId, observation);
        store.changeCapacityBeforeReady.set(true);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new CapturingBackend())) {
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
            Reply reply =
                    runtime.route()
                            .requestToSpot(spotId, new InitialProbe())
                            .instanceSpot(TYPE)
                            .inMesh(MESH)
                            .timeout(WAIT)
                            .submit(Reply.class)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertFalse(store.changeCapacityBeforeReady.get());
            assertEquals(List.of(reply.generation()), observation.initializations);
            assertEquals(List.of(reply.generation()), observation.configureGenerations);
            var ready = snapshot(new ZLinkProviderLocationRepository(store), spotId);
            assertEquals(ZLinkPlacementAllocationState.ACTIVE, ready.allocation().state());
            assertTrue(ready.pendingCreation().isEmpty());
            assertEquals(0, observation.closingCalls.get());
        }
    }

    @Test
    void pendingMessageAcceptedBeforeCloseRunsOnlyInTheNewIncarnation() throws Exception {
        run(null, "Serving", true, true, false);
    }

    @Test
    void reincarnationConfigureFailureDeletesGenerationAndFailsPendingRequest() throws Exception {
        run(null, "Serving", true, false, true, true);
    }

    /** A generation that starts before the relocation inventory is part of it (§7, §12). */
    @Test
    void hostRelocationWaitsForAReincarnationThatAlreadyStarted() throws Exception {
        String spotId = "java-close-relocation-boundary-" + UUID.randomUUID();
        Observation observation = new Observation(false, true);
        observation.reincarnationRelease = new CompletableFuture<>();
        current = observation;
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(new ObservedStore(spotId, observation));
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        options.addRouteMesh(MESH)
                .listen("inproc://" + spotId)
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());
        try (ArrivalLog flow = new ArrivalLog(spotId);
                ZLinkFrameworkRuntime runtime =
                        ZLinkFrameworkRuntimeTestAccess.start(
                                options, new ZLinkJavaBackendAdapterFactory())) {
            try {
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
                runtime.route()
                        .requestToSpot(spotId, new InitialProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .timeout(WAIT)
                        .submit(Reply.class);
                observation.initialHandlerEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var pending = pending(runtime, spotId, true);
                flow.ownerArrival.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                // A relocation that ended before does not refuse the new generation.
                spots.beginRelocation();
                spots.cancelRelocation();
                observation.activeRelease.complete(null);
                observation.closingRelease.complete(null);
                observation.reincarnationEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);

                var accepted = spots.beginRelocation().toCompletableFuture();
                assertFalse(accepted.isDone());

                observation.reincarnationRelease.complete(null);
                accepted.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertTrue(spots.instanceSpotActivations.containsKey(spotId));
                spots.cancelRelocation();
                assertEquals(
                        observation.reincarnatedGeneration,
                        pending.get(WAIT.toSeconds(), TimeUnit.SECONDS).generation());
            } finally {
                observation.activeRelease.complete(null);
                observation.closingRelease.complete(null);
                observation.reincarnationRelease.complete(null);
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void shutdownClosingWaitDoesNotOwnExplicitCloseCallback() throws Exception {
        String spotId = "java-close-shutdown-overlap-" + UUID.randomUUID();
        Observation observation = new Observation(false, false);
        observation.closingRelease.complete(null);
        current = observation;
        ObservedStore store = new ObservedStore(spotId, observation);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.setDefaultRequestTimeout(Duration.ofSeconds(7));
        options.addLocationStore(store);
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new CapturingBackend())) {
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
            runtime.route()
                    .requestToSpot(spotId, new InitialProbe())
                    .instanceSpot(TYPE)
                    .inMesh(MESH)
                    .timeout(WAIT)
                    .submit(Reply.class)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            ZLinkInstanceSpotActivation activation =
                    (systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                                    runtime))
                            .instanceSpotActivations.get(spotId);
            CompletableFuture<Void> started = new CompletableFuture<>();
            CompletableFuture<Void> release = new CompletableFuture<>();
            CompletionStage<Void> accepted =
                    activation
                            .context
                            .ownerQueue()
                            .enqueuePreviouslyAccepted(
                                    () -> {
                                        started.complete(null);
                                        return release;
                                    });
            try {
                started.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var before = java.time.Instant.now();
                CompletionStage<Boolean> explicit = activation.closeExplicit();
                var after = java.time.Instant.now();
                CompletionStage<Void> shutdown =
                        activation.closingStage(
                                ZLinkSpotCloseReason.HOST_SHUTDOWN, java.time.Instant.now());
                assertFalse(shutdown.toCompletableFuture().isDone());
                release.complete(null);
                accepted.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertTrue(explicit.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS));
                shutdown.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertEquals(1, observation.closingCalls.get());
                assertTrue(!observation.closingDeadline.isBefore(before.plusSeconds(7)));
                assertTrue(!observation.closingDeadline.isAfter(after.plusSeconds(7)));
            } finally {
                release.complete(null);
            }
        }
    }

    static void runReadyRouteCase(JsonNode routeCase) throws Exception {
        JsonNode given = routeCase.path("given");
        JsonNode expected = routeCase.path("expect");
        assertEquals("mismatch", given.path("ownerFence").asText());
        for (JsonNode intent : given.path("instanceIntent")) {
            String spotId = "java-stale-ready-" + UUID.randomUUID();
            Observation observation = new Observation(false, false);
            current = observation;
            ObservedStore store = new ObservedStore(spotId, observation);
            var repository = new ZLinkProviderLocationRepository(store);
            var options = new DefaultZLinkFrameworkOptions();
            options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
            options.addLocationStore(store);
            options.addRelocationStore(
                    new systems.zlink.framework.runtime.InMemoryRelocationStore());
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            options.addRouteMesh(MESH)
                    .listen("tcp://127.0.0.1:0")
                    .setRoutingId(RoutingId.from(spotId))
                    .objects()
                    .server()
                    .addEntrySpot(Entry.class)
                    .addInstanceSpotFactory(
                            TYPE, Instance.class, factory -> factory.disableRelocation());
            CapturingBackend backend = new CapturingBackend();
            try (ArrivalLog flow = new ArrivalLog(spotId);
                    ZLinkFrameworkRuntime runtime =
                            ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
                try {
                    runtime.route()
                            .requestToSpot(spotId, new InitialProbe())
                            .instanceSpot(TYPE)
                            .inMesh(MESH)
                            .timeout(WAIT)
                            .submit(Reply.class)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var before = snapshot(repository, spotId);
                    var authority =
                            new ZLinkServiceAuthorityPayloadCodec()
                                    .decode(before.payload())
                                    .orElseThrow();
                    var route =
                            new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                    authority.nodeRid(),
                                    authority.nodeGeneration(),
                                    spotId,
                                    before.objectGeneration(),
                                    before.ownerId(),
                                    before.authorityOwnerGeneration() + 1,
                                    before.ownerLeaseGeneration(),
                                    before.storeVersion());
                    ZLinkStoreReadResult readyRecord = store.currentAuthority();
                    if (given.path("authority").asText().equals("Missing")) {
                        runtime.route()
                                .sendToSpot(spotId, new CloseProbe())
                                .instanceSpot(TYPE)
                                .inMesh(MESH)
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        observation.closingEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        observation.closingRelease.complete(null);
                        assertTrue(observation.closeResult.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                        assertInstanceOf(
                                ZLinkAuthorityMissing.class,
                                repository
                                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                        .toCompletableFuture()
                                        .get(WAIT.toSeconds(), TimeUnit.SECONDS));
                    }
                    int factoriesBefore = observation.configureGenerations.size();
                    int handlersBefore = observation.pendingGenerations.size();
                    int placementBefore = store.missingPlacementAttempts.get();
                    AtomicInteger terminalCount = new AtomicInteger();
                    ZLinkFrameworkException failure = null;
                    String sendDiagnostic = null;
                    boolean replied = false;
                    if (given.path("messageKind").asText().equals("request")
                            && intent.asBoolean()
                            && given.path("authority").asText().equals("Missing")) {
                        //  The caller read the released Ready record and sends to its fence.
                        store.staleAuthorityRead.set(readyRecord);
                        try {
                            runtime.route()
                                    .requestToSpot(spotId, new PendingProbe())
                                    .instanceSpot(TYPE)
                                    .inMesh(MESH)
                                    .timeout(WAIT)
                                    .submit(Reply.class)
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            replied = true;
                        } catch (java.util.concurrent.ExecutionException terminal) {
                            failure =
                                    assertInstanceOf(
                                            ZLinkFrameworkException.class, terminal.getCause());
                        }
                        terminalCount.incrementAndGet();
                    } else if (given.path("messageKind").asText().equals("request")) {
                        Throwable terminal =
                                ZLinkJavaReadyRouteTestAccess.rejectReadyRequest(
                                                backend.mesh,
                                                route,
                                                intent.asBoolean(),
                                                terminalCount)
                                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        failure = assertInstanceOf(ZLinkFrameworkException.class, terminal);
                    } else {
                        var sourceOptions = new DefaultZLinkFrameworkOptions();
                        sourceOptions
                                .configureLocations()
                                .setOwnerLeaseFencingMargin(Duration.ofNanos(1));
                        sourceOptions.addLocationStore(store.inner);
                        sourceOptions
                                .addRouteMesh(MESH)
                                .listen("tcp://127.0.0.1:0")
                                .setRoutingId(RoutingId.from(spotId + "-source"))
                                .objects()
                                .server()
                                .addEntrySpot(Entry.class);
                        CapturingBackend sourceBackend = new CapturingBackend();
                        try (var sourceRuntime =
                                ZLinkFrameworkRuntimeTestAccess.start(
                                        sourceOptions, sourceBackend)) {
                            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(sourceRuntime);
                            observeUntil(
                                            runtime.routeMeshRuntime().observe(MESH, 8),
                                            status ->
                                                    status.isReady() && status.readyPeerCount() > 0,
                                            null)
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            observeUntil(
                                            sourceRuntime.routeMeshRuntime().observe(MESH, 8),
                                            status ->
                                                    status.isReady() && status.readyPeerCount() > 0,
                                            null)
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            long sourceGeneration =
                                    backend.mesh.peers().stream()
                                            .filter(
                                                    peer ->
                                                            peer.routingId()
                                                                    .equals(
                                                                            sourceBackend.mesh
                                                                                    .routingId()))
                                            .findFirst()
                                            .orElseThrow()
                                            .lifecycleGeneration();
                            var serializer = new ZLinkJsonMessageSerializer();
                            try (Message payload =
                                    Message.from(
                                            serializer.serialize(new PendingProbe()).bytes())) {
                                List<Message> parts =
                                        new ZLinkSpotRouteMessages(serializer)
                                                .encodeSend(
                                                        MESH,
                                                        Optional.of(
                                                                PendingProbe.class.getSimpleName()),
                                                        ZLinkFrameworkMultipartView.owned(payload),
                                                        null,
                                                        Map.of(),
                                                        null);
                                try {
                                    ZLinkJavaReadyRouteTestAccess.sendReady(
                                                    sourceBackend.mesh,
                                                    route,
                                                    sourceGeneration,
                                                    intent.asBoolean(),
                                                    parts)
                                            .toCompletableFuture()
                                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                                } finally {
                                    parts.forEach(Message::close);
                                }
                            }
                            String dropped =
                                    flow.sendDropped.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            assertTrue(
                                    dropped.contains("error_type=ZLinkFrameworkException"),
                                    dropped);
                            sendDiagnostic = dropped;
                        }
                    }
                    if (given.path("messageKind").asText().equals("send"))
                        assertEquals(1, flow.sendDiagnosticCount.get());
                    for (var fields = expected.fields(); fields.hasNext(); ) {
                        var field = fields.next();
                        switch (field.getKey()) {
                            case "messageTerminal" ->
                                    assertEquals(
                                            field.getValue().asText(),
                                            replied
                                                    ? "reply"
                                                    : failure.kind()
                                                                    == ZLinkFrameworkErrorKind
                                                                            .UNAVAILABLE
                                                            ? "Unavailable"
                                                            : failure.kind().toString());
                            case "messageTerminalCount" ->
                                    assertEquals(field.getValue().asInt(), terminalCount.get());
                            case "surface", "reason" ->
                                    assertTrue(
                                            sendDiagnostic.contains(
                                                    field.getKey()
                                                            + "="
                                                            + field.getValue().asText()),
                                            sendDiagnostic);
                            case "diagnostics" ->
                                    assertTrue(
                                            sendDiagnostic.contains(
                                                    "error_type=ZLinkFrameworkException"),
                                            sendDiagnostic);
                            case "handlerCalls" ->
                                    assertEquals(
                                            field.getValue().asInt(),
                                            observation.pendingGenerations.size() - handlersBefore);
                            case "factoryCalls" ->
                                    assertEquals(
                                            field.getValue().asInt(),
                                            observation.configureGenerations.size()
                                                    - factoriesBefore);
                            case "missingPlacementCalls" ->
                                    assertEquals(
                                            field.getValue().asInt(),
                                            store.missingPlacementAttempts.get() - placementBefore);
                            default -> fail("unknown Ready route expectation " + field.getKey());
                        }
                    }
                } finally {
                    observation.activeRelease.complete(null);
                    observation.closingRelease.complete(null);
                }
            }
        }
    }

    private static final class CapturingBackend implements ZLinkBackendAdapterProvider {
        private final ZLinkJavaBackendAdapterFactory delegate =
                new ZLinkJavaBackendAdapterFactory();
        ZLinkInternalMeshNode mesh;

        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createChannelAdapter(options);
        }

        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createSpotAdapter(options);
        }

        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createStreamAdapter(options);
        }

        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            return delegate.createMonitoringAdapter(options);
        }

        public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
            var adapter = delegate.createMeshAdapter(options);
            return (context, name) -> {
                mesh = adapter.createMeshNode(context, name);
                return mesh;
            };
        }
    }

    static void runSuccessorClose(JsonNode scenario) throws Exception {
        assertEquals("successor-context-close-retains-next-intent", scenario.path("name").asText());
        String spotId = "java-successor-close-" + UUID.randomUUID();
        Observation observation = new Observation(false, false);
        current = observation;
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(new ObservedStore(spotId, observation));
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        options.addRouteMesh(MESH)
                .listen("inproc://" + spotId)
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());
        try (ArrivalLog flow = new ArrivalLog(spotId);
                var runtime =
                        ZLinkFrameworkRuntimeTestAccess.start(
                                options, new ZLinkJavaBackendAdapterFactory())) {
            try {
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
                runtime.route()
                        .requestToSpot(spotId, new InitialProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .timeout(WAIT)
                        .submit(Reply.class)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                runtime.route()
                        .sendToSpot(spotId, new CloseProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                observation.closingEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var first = pending(runtime, spotId, true, new PendingProbe("close"));
                flow.ownerArrival.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var second = pending(runtime, spotId, true);
                flow.secondOwnerArrival.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                observation.closingRelease.complete(null);
                Reply firstReply = first.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                Reply secondReply = second.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var expected = scenario.path("expect");
                List<Integer> incarnations =
                        List.of(
                                observation.initializations.indexOf(firstReply.generation()) + 1,
                                observation.initializations.indexOf(secondReply.generation()) + 1);
                assertEquals(
                        expected.path("handlerIncarnations").get(0).asInt(), incarnations.get(0));
                assertEquals(
                        expected.path("handlerIncarnations").get(1).asInt(), incarnations.get(1));
                assertEquals(
                        expected.path("closeResults").get(0).asBoolean(),
                        observation.closeResult.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals(
                        expected.path("closeResults").get(1).asBoolean(),
                        observation.successorClose.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals(2, observation.terminals.get());
                assertEquals(2, observation.closingCalls.get());
                assertEquals("durable-state", firstReply.restored());
                assertEquals("durable-state", secondReply.restored());
            } finally {
                observation.closingRelease.complete(null);
            }
        }
    }

    static void runBranch(JsonNode branch) throws Exception {
        String name = branch.path("name").asText();
        assertTrue(BRANCHES.contains(name), "unknown close branch " + name);
        if (name.equals("intent-after-release-decision-refused-before-admission")) {
            runIntentAfterReleaseDecision(branch);
        } else if (name.equals("release-during-host-drain-or-relocation")) {
            for (JsonNode host : branch.path("given").path("host")) {
                if (host.asText().equals("Relocating")) {
                    for (JsonNode seal : branch.path("given").path("relocationSeal"))
                        run(branch, host.asText(), true, false, false, false, seal.asText());
                } else {
                    run(branch, host.asText(), true, false, false);
                }
            }
        } else {
            boolean intent = branch.path("given").path("pendingIntent").asBoolean(false);
            boolean failing = name.equals("reincarnate-initialization-fails");
            run(branch, "Serving", intent, false, failing);
        }
    }

    /**
     * Close step 3 decides release with no Instance intent message waiting, and the Store holds its
     * Delete. An Instance intent message arriving at the owner in that window is refused before
     * admission with the owner fence code, so the caller re-reads authority instead of waiting for
     * an incarnation this Close never creates.
     */
    @SuppressWarnings("unchecked")
    private static void runIntentAfterReleaseDecision(JsonNode branch) throws Exception {
        String spotId = "java-close-late-intent-" + UUID.randomUUID();
        Observation observation = new Observation(false, false);
        current = observation;
        ObservedStore store = new ObservedStore(spotId, observation);
        var repository = new ZLinkProviderLocationRepository(store);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        options.addRelocationStore(new systems.zlink.framework.runtime.InMemoryRelocationStore());
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());
        CapturingBackend backend = new CapturingBackend();
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
            try {
                runtime.route()
                        .requestToSpot(spotId, new InitialProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .timeout(WAIT)
                        .submit(Reply.class)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                var before = snapshot(repository, spotId);
                var authority =
                        new ZLinkServiceAuthorityPayloadCodec()
                                .decode(before.payload())
                                .orElseThrow();
                var route =
                        new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                authority.nodeRid(),
                                authority.nodeGeneration(),
                                spotId,
                                before.objectGeneration(),
                                before.ownerId(),
                                before.authorityOwnerGeneration(),
                                before.ownerLeaseGeneration(),
                                before.storeVersion());
                ZLinkInstanceSpotActivation activation =
                        (systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                                        runtime))
                                .instanceSpotActivations.get(spotId);
                store.deleteHold = new CompletableFuture<>();
                runtime.route()
                        .sendToSpot(spotId, new CloseProbe())
                        .instanceSpot(TYPE)
                        .inMesh(MESH)
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                observation.closingEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                observation.closingRelease.complete(null);
                //  Step 3 has decided release: its Delete waits in the Store.
                store.deleteRequested.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                AtomicInteger terminalCount = new AtomicInteger();
                var serializer = new ZLinkJsonMessageSerializer();
                // The request parts hold this payload, and raw ingress owns them: its rejection
                // callback closes them. Closing the payload here as well double-closed the
                // native handle (INVALID_HANDLE, #5355).
                Message payload = Message.from(serializer.serialize(new PendingProbe()).bytes());
                CompletableFuture<Throwable> terminal =
                        ZLinkJavaReadyRouteTestAccess.rejectReadyRequest(
                                backend.mesh,
                                route,
                                true,
                                new ZLinkSpotRouteMessages(serializer)
                                        .encodeRequest(
                                                MESH,
                                                Optional.of(PendingProbe.class.getSimpleName()),
                                                payload,
                                                null,
                                                Map.of(),
                                                null,
                                                WAIT),
                                terminalCount);
                long deadline = System.nanoTime() + WAIT.toNanos();
                while (!terminal.isDone()
                        && activation
                                .context
                                .ownerQueue()
                                .pendingMessages()
                                .toCompletableFuture()
                                .join()
                                .isEmpty()) {
                    if (System.nanoTime() > deadline)
                        throw new TimeoutException("late Instance intent message was not decided");
                    Thread.sleep(2);
                }
                store.deleteHold.complete(null);
                assertTrue(observation.closeResult.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                Throwable terminalError = terminal.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                while (terminalError instanceof CompletionException)
                    terminalError = terminalError.getCause();
                ZLinkFrameworkException failure =
                        assertInstanceOf(ZLinkFrameworkException.class, terminalError);
                JsonNode expected = branch.path("expect");
                Set<String> expectedKeys =
                        Set.of(
                                "order",
                                "authority",
                                "oldHandlerCalls",
                                "newHandlerCalls",
                                "factoryCalls",
                                "messageTerminal",
                                "messageFailureCode",
                                "messageTerminalCount");
                expected.fieldNames()
                        .forEachRemaining(
                                key ->
                                        assertTrue(
                                                expectedKeys.contains(key),
                                                "unknown close branch expectation " + key));
                List<String> order = new ArrayList<>();
                expected.path("order").forEach(item -> order.add(item.asText()));
                assertOrdered(observation.events, order);
                assertEquals("Missing", expected.path("authority").asText());
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        repository
                                .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals(
                        expected.path("oldHandlerCalls").asInt()
                                + expected.path("newHandlerCalls").asInt(),
                        observation.pendingGenerations.size());
                assertEquals(
                        expected.path("factoryCalls").asInt(),
                        observation.initializations.size() - 1);
                assertEquals("Unavailable", expected.path("messageTerminal").asText());
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, failure.kind(), failure.toString());
                assertEquals("spotMoving", expected.path("messageFailureCode").asText());
                assertEquals(
                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                        systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                                .causeCode(failure));
                assertEquals(expected.path("messageTerminalCount").asInt(), terminalCount.get());
            } finally {
                if (store.deleteHold != null) store.deleteHold.complete(null);
                observation.closingRelease.complete(null);
            }
        }
    }

    private static void run(
            JsonNode branch,
            String host,
            boolean intent,
            boolean queuedBeforeClose,
            boolean failInitialization)
            throws Exception {
        run(branch, host, intent, queuedBeforeClose, failInitialization, false);
    }

    private static void run(
            JsonNode branch,
            String host,
            boolean intent,
            boolean queuedBeforeClose,
            boolean failInitialization,
            boolean failConfigure)
            throws Exception {
        run(branch, host, intent, queuedBeforeClose, failInitialization, failConfigure, "before");
    }

    private static void run(
            JsonNode branch,
            String host,
            boolean intent,
            boolean queuedBeforeClose,
            boolean failInitialization,
            boolean failConfigure,
            String relocationSeal)
            throws Exception {
        String spotId = "java-close-instance-" + UUID.randomUUID();
        Observation observation = new Observation(failInitialization, queuedBeforeClose);
        observation.failConfigure = failConfigure;
        // Keep the host open until pending-message diagnostics have reached the provider.
        if (host.equals("Draining")) observation.hostCloseRelease = new CompletableFuture<>();
        current = observation;
        ObservedStore store = new ObservedStore(spotId, observation);
        ZLinkProviderLocationRepository repository = new ZLinkProviderLocationRepository(store);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var node = options.addRouteMesh(MESH);
        node.listen(host.equals("Relocating") ? "tcp://127.0.0.1:0" : "inproc://" + spotId)
                .setRoutingId(RoutingId.from(spotId));
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addInstanceSpotFactory(
                TYPE, Instance.class, factory -> factory.disableRelocation());
        DefaultZLinkFrameworkOptions targetOptions = null;
        if (!host.equals("Serving")) addRelocationHold(objects);
        if (host.equals("Relocating")) {
            targetOptions = new DefaultZLinkFrameworkOptions();
            targetOptions.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
            targetOptions.addLocationStore(store.inner);
            var targetObjects =
                    targetOptions
                            .addRouteMesh(MESH)
                            .listen("tcp://127.0.0.1:0")
                            .setRoutingId(RoutingId.from(spotId + "-target"))
                            .objects()
                            .server();
            targetObjects.addEntrySpot(Entry.class);
            addRelocationHold(targetObjects);
        }
        String name = branch == null ? "pending-before-close" : branch.path("name").asText();
        try (ArrivalLog flow = new ArrivalLog(spotId);
                ZLinkFrameworkRuntime runtime =
                        ZLinkFrameworkRuntimeTestAccess.start(
                                options, new ZLinkJavaBackendAdapterFactory())) {
            try {
                ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(runtime);
                if (!host.equals("Serving")) {
                    String holdId = spotId + "-hold";
                    var hold =
                            runtime.spotManager()
                                    .getOrCreate(holdId, RELOCATION_HOLD_TYPE)
                                    .submit()
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertEquals(
                            RoutingId.from(spotId),
                            hold.spot().nodeRid(),
                            "Relocating fixture hold must belong to the source host");
                    runtime.route()
                            .requestToSpot(holdId, new InitialProbe())
                            .inMesh(MESH)
                            .timeout(WAIT)
                            .submit(Reply.class)
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                }
                long targetStartStartedAt =
                        targetOptions == null ? Long.MIN_VALUE : System.nanoTime();
                long targetStartCompletedAt = Long.MIN_VALUE;
                ZLinkFrameworkRuntime target;
                try {
                    target =
                            targetOptions == null
                                    ? null
                                    : ZLinkFrameworkRuntimeTestAccess.start(
                                            targetOptions, new ZLinkJavaBackendAdapterFactory());
                    if (targetOptions != null) targetStartCompletedAt = System.nanoTime();
                } catch (Exception | AssertionError failure) {
                    failure.addSuppressed(
                            new AssertionError(
                                    peerReadinessTrace(
                                            targetStartStartedAt,
                                            targetStartCompletedAt,
                                            Long.MIN_VALUE,
                                            Long.MIN_VALUE,
                                            runtime.routeMeshRuntime().snapshot(MESH),
                                            null)));
                    throw failure;
                }
                try (target) {
                    if (host.equals("Relocating")) {
                        AtomicLong sourceReadyFirstObservedAt = new AtomicLong(Long.MIN_VALUE);
                        AtomicLong targetReadyFirstObservedAt = new AtomicLong(Long.MIN_VALUE);
                        try {
                            ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(target);
                            observeUntil(
                                            runtime.routeMeshRuntime().observe(MESH, 8),
                                            status ->
                                                    status.isReady() && status.readyPeerCount() > 0,
                                            (status, ready) -> {
                                                if (ready)
                                                    sourceReadyFirstObservedAt.compareAndSet(
                                                            Long.MIN_VALUE, System.nanoTime());
                                            })
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            observeUntil(
                                            target.routeMeshRuntime().observe(MESH, 8),
                                            status ->
                                                    status.isReady() && status.readyPeerCount() > 0,
                                            (status, ready) -> {
                                                if (ready)
                                                    targetReadyFirstObservedAt.compareAndSet(
                                                            Long.MIN_VALUE, System.nanoTime());
                                            })
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        } catch (Exception | AssertionError failure) {
                            failure.addSuppressed(
                                    new AssertionError(
                                            peerReadinessTrace(
                                                    targetStartStartedAt,
                                                    targetStartCompletedAt,
                                                    sourceReadyFirstObservedAt.get(),
                                                    targetReadyFirstObservedAt.get(),
                                                    runtime.routeMeshRuntime().snapshot(MESH),
                                                    target.routeMeshRuntime().snapshot(MESH))));
                            throw failure;
                        }
                    }
                    CompletableFuture<Reply> initial =
                            runtime.route()
                                    .requestToSpot(spotId, new InitialProbe())
                                    .instanceSpot(TYPE)
                                    .inMesh(MESH)
                                    .timeout(WAIT)
                                    .submit(Reply.class)
                                    .toCompletableFuture();
                    observation.initialHandlerEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    ZLinkAuthoritySnapshot before = snapshot(repository, spotId);
                    CompletableFuture<Reply> pending = null;
                    if (queuedBeforeClose) {
                        pending = pending(runtime, spotId, true);
                        flow.ownerArrival.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        observation.hostCloseRelease.complete(null);
                        observation.activeRelease.complete(null);
                    } else {
                        assertEquals(
                                before.objectGeneration(),
                                initial.get(WAIT.toSeconds(), TimeUnit.SECONDS).generation());
                        runtime.route()
                                .sendToSpot(spotId, new CloseProbe())
                                .instanceSpot(TYPE)
                                .inMesh(MESH)
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    }
                    try {
                        CompletableFuture.anyOf(observation.closingEntered, observation.closeResult)
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    } catch (TimeoutException error) {
                        throw new AssertionError(
                                "Close progress timed out: events="
                                        + observation.events
                                        + ", closeResult.isDone="
                                        + observation.closeResult.isDone()
                                        + ", closingEntered.isDone="
                                        + observation.closingEntered.isDone(),
                                error);
                    }
                    assertTrue(
                            observation.closingEntered.isDone(),
                            "Close must enter OnClosing before its terminal result");
                    observation.closingEntered.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertEquals(0, observation.pendingGenerations.size());
                    if (intent && !queuedBeforeClose) {
                        pending = pending(runtime, spotId, true);
                        flow.ownerArrival.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        if (!host.equals("Serving")) {
                            runtime.route()
                                    .sendToSpot(spotId, new PendingProbe())
                                    .instanceSpot(TYPE)
                                    .inMesh(MESH)
                                    .submit()
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            flow.sendArrival.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        }
                    } else if (name.equals("closing-message-without-intent")) {
                        pending = pending(runtime, spotId, false);
                        assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, failure(pending).kind());
                        assertEquals(1, observation.terminals.get());
                    }
                    CompletionStage<?> hostOperation = null;
                    if (host.equals("Draining")) {
                        hostOperation = runtime.shutdown(WAIT);
                        awaitHostState(runtime, ZLinkFrameworkRuntimeState.DRAINING, hostOperation);
                    } else if (host.equals("Relocating")) {
                        hostOperation =
                                runtime.relocate(
                                        new ZLinkFrameworkRelocationOptions(
                                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                                null,
                                                WAIT));
                        awaitHostState(
                                runtime, ZLinkFrameworkRuntimeState.RELOCATING, hostOperation);
                    }
                    if (host.equals("Relocating")) {
                        // Only the before/after seal fixture needs private mesh drain access.
                        var drains =
                                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
                                        .meshDrains(runtime);
                        assertFalse(drains.isSealed(MESH));
                        if (relocationSeal.equals("after")) {
                            drains.seal(MESH);
                            assertTrue(drains.isSealed(MESH));
                        }
                    }
                    observation.closingRelease.complete(null);
                    if (failInitialization) {
                        observation
                                .closeResult
                                .handle(
                                        (result, error) -> {
                                            observation.events.add(
                                                    "closeResult=" + result + ";error=" + error);
                                            flow.record(
                                                    "closeResult=" + result + ";error=" + error);
                                            return null;
                                        })
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    } else {
                        assertTrue(observation.closeResult.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                    }
                    boolean recreated = intent && host.equals("Serving") && !failInitialization;
                    if (pending != null && !name.equals("closing-message-without-intent")) {
                        if (recreated) {
                            Reply reply = pending.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            assertNotEquals(before.objectGeneration(), reply.generation());
                            assertEquals("durable-state", reply.restored());
                            assertEquals(
                                    List.of(reply.generation()), observation.pendingGenerations);
                        } else {
                            ZLinkFrameworkException terminal = failure(pending);
                            if (failInitialization) {
                                assertEquals(
                                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE, terminal.kind());
                                assertInstanceOf(IllegalStateException.class, terminal.getCause());
                                assertTrue(terminal.metadata().isEmpty());
                            } else if (!host.equals("Serving")) {
                                assertEquals(
                                        host.equals("Draining")
                                                ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                                                : ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        terminal.kind());
                            }
                        }
                        assertEquals(1, observation.terminals.get());
                    }
                    assertEquals(1, observation.closingCalls.get());
                    assertTrue(observation.oldTimer.isDisposed());
                    assertEquals(0, observation.timerCalls.get());
                    assertOrdered(
                            observation.events,
                            List.of("closingCommitted", "onClosing", "localResourcesReleased"));
                    assertFalse(observation.pendingGenerations.contains(before.objectGeneration()));
                    if (recreated) {
                        ZLinkAuthoritySnapshot after = snapshot(repository, spotId);
                        assertNotEquals(before.objectGeneration(), after.objectGeneration());
                        assertNotEquals(
                                before.authorityOwnerGeneration(),
                                after.authorityOwnerGeneration());
                        assertEquals(before.ownerId(), after.ownerId());
                        assertEquals(before.ownerLeaseGeneration(), after.ownerLeaseGeneration());
                        assertEquals(before.allocation(), after.allocation());
                        assertEquals(2, observation.initializations.size());
                        assertOrdered(
                                observation.events,
                                List.of(
                                        "authorityReincarnated",
                                        "newIncarnationInitialized",
                                        "storedStateRestored",
                                        "pendingIntentMessagesExecuted"));
                    } else {
                        boolean missingPlacementBeforeInspection = flow.missingPlacement.isDone();
                        assertInstanceOf(
                                ZLinkAuthorityMissing.class,
                                repository
                                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                        .toCompletableFuture()
                                        .get(WAIT.toSeconds(), TimeUnit.SECONDS));
                        assertTrue(observation.pendingGenerations.isEmpty());
                        if (failInitialization) {
                            if (failConfigure) {
                                assertEquals(1, observation.initializations.size());
                                assertEquals(2, observation.configureGenerations.size());
                                assertNotEquals(
                                        before.objectGeneration(),
                                        observation.configureGenerations.getLast());
                                assertEquals(
                                        observation.configureGenerations.getLast(),
                                        observation.deletedGeneration);
                            } else {
                                assertEquals(2, observation.initializations.size());
                                assertNotEquals(
                                        before.objectGeneration(),
                                        observation.initializations.getLast());
                                assertEquals(
                                        observation.initializations.getLast(),
                                        observation.deletedGeneration);
                            }
                            assertOrdered(
                                    observation.events,
                                    List.of(
                                            "authorityReincarnated",
                                            "newGenerationDeleted",
                                            "pendingMessagesTypedFailure"));
                        } else {
                            assertEquals(1, observation.initializations.size());
                            assertTrue(observation.events.contains("authorityReleased"));
                        }
                        if (!host.equals("Serving"))
                            assertFalse(
                                    missingPlacementBeforeInspection,
                                    "accepted intent must not enter Missing placement after"
                                            + " release");
                        if (!host.equals("Serving")) {
                            String dropped =
                                    flow.sendDropped.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            assertTrue(dropped.contains("action=drop"));
                            assertTrue(
                                    dropped.contains(
                                            "reason="
                                                    + (host.equals("Draining")
                                                            ? "shutdown"
                                                            : "stale_target")));
                        }
                    }
                    if (branch != null) {
                        JsonNode expected = branch.path("expect");
                        Set<String> expectedKeys =
                                Set.of(
                                        "order",
                                        "authority",
                                        "objectGeneration",
                                        "authorityOwnerGeneration",
                                        "owner",
                                        "lease",
                                        "capacity",
                                        "oldHandlerCalls",
                                        "newHandlerCalls",
                                        "factoryCalls",
                                        "thisHostFactoryCalls",
                                        "messageTerminal",
                                        "messageTerminalCount",
                                        "messageTerminalByHost",
                                        "sendDiagnosticsByHost",
                                        "missingPlacementCalls");
                        expected.fieldNames()
                                .forEachRemaining(
                                        key ->
                                                assertTrue(
                                                        expectedKeys.contains(key),
                                                        "unknown close branch expectation " + key));
                        List<String> order = new ArrayList<>();
                        expected.path("order").forEach(item -> order.add(item.asText()));
                        assertOrdered(observation.events, order);
                        if (expected.has("authority")) {
                            assertEquals(
                                    recreated ? "Ready" : "Missing",
                                    expected.path("authority").asText());
                        }
                        if (expected.has("factoryCalls")) {
                            assertEquals(
                                    expected.path("factoryCalls").asInt(),
                                    observation.initializations.size() - 1);
                        }
                        if (expected.has("thisHostFactoryCalls")) {
                            assertEquals(
                                    expected.path("thisHostFactoryCalls").asInt(),
                                    observation.initializations.size() - 1);
                        }
                        if (expected.has("objectGeneration")) {
                            assertEquals(
                                    "storeIssuedDifferent",
                                    expected.path("objectGeneration").asText());
                            assertNotEquals(
                                    before.objectGeneration(), observation.reincarnatedGeneration);
                            assertEquals(
                                    observation.reincarnatedGeneration,
                                    observation.initializations.getLast());
                        }
                        if (expected.has("authorityOwnerGeneration")) {
                            assertEquals(
                                    "storeIssuedDifferent",
                                    expected.path("authorityOwnerGeneration").asText());
                            assertNotEquals(
                                    before.authorityOwnerGeneration(),
                                    observation.reincarnatedOwnerGeneration);
                        }
                        if (expected.has("messageTerminal")) {
                            assertEquals(
                                    name.equals("closing-message-without-intent")
                                            ? "NotFound"
                                            : recreated ? "reply" : "typedFailure",
                                    expected.path("messageTerminal").asText());
                        }
                        assertEquals(
                                expected.path("oldHandlerCalls").asInt(),
                                observation.pendingGenerations.stream()
                                        .filter(g -> g == before.objectGeneration())
                                        .count());
                        if (expected.has("newHandlerCalls")) {
                            assertEquals(
                                    expected.path("newHandlerCalls").asInt(),
                                    observation.pendingGenerations.size());
                        }
                        if (expected.has("messageTerminalByHost")) {
                            String terminal =
                                    host.equals("Draining") ? "ShuttingDown" : "Unavailable";
                            assertEquals(
                                    expected.path("messageTerminalByHost").path(host).asText(),
                                    terminal);
                            assertEquals(
                                    terminal.equals("ShuttingDown")
                                            ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                                            : ZLinkFrameworkErrorKind.UNAVAILABLE,
                                    failure(pending).kind());
                        }
                        if (expected.has("sendDiagnosticsByHost")) {
                            String dropped =
                                    flow.sendDropped.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                            JsonNode diagnostic = expected.path("sendDiagnosticsByHost").path(host);
                            assertTrue(
                                    dropped.contains("error_type=ZLinkFrameworkException"),
                                    dropped);
                            assertTrue(
                                    dropped.contains(
                                            "surface=" + diagnostic.path("surface").asText()),
                                    dropped);
                            assertTrue(
                                    dropped.contains(
                                            "reason=" + diagnostic.path("reason").asText()),
                                    dropped);
                        }
                        if (expected.has("missingPlacementCalls")) {
                            assertEquals(
                                    expected.path("missingPlacementCalls").asInt(),
                                    flow.missingPlacementCalls.get());
                        }
                        if (expected.has("messageTerminalCount")) {
                            assertEquals(
                                    expected.path("messageTerminalCount").asInt(),
                                    observation.terminals.get());
                        }
                    }
                    if (host.equals("Relocating")) {
                        runtime.shutdown(WAIT)
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    }
                    observation.hostCloseRelease.complete(null);
                    if (hostOperation != null) {
                        hostOperation.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    }
                    if (!host.equals("Serving")) assertEquals(1, flow.sendDiagnosticCount.get());
                }
            } finally {
                observation.hostCloseRelease.complete(null);
                observation.activeRelease.complete(null);
                observation.closingRelease.complete(null);
            }
        } finally {
            observation.hostCloseRelease.complete(null);
            observation.activeRelease.complete(null);
            observation.closingRelease.complete(null);
        }
    }

    private static CompletableFuture<Reply> pending(
            ZLinkFrameworkRuntime runtime, String spotId, boolean intent) {
        return pending(runtime, spotId, intent, new PendingProbe());
    }

    private static CompletableFuture<Reply> pending(
            ZLinkFrameworkRuntime runtime, String spotId, boolean intent, PendingProbe probe) {
        var request = runtime.route().requestToSpot(spotId, probe).inMesh(MESH).timeout(WAIT);
        if (intent) request = request.instanceSpot(TYPE);
        Observation observation = current;
        return request.submit(Reply.class)
                .whenComplete(
                        (reply, error) -> {
                            observation.terminals.incrementAndGet();
                            if (error != null) {
                                observation.events.add(
                                        observation.events.contains("authorityReleased")
                                                ? "pendingMessagesTerminated"
                                                : "pendingMessagesTypedFailure");
                            }
                        })
                .toCompletableFuture();
    }

    private static ZLinkFrameworkException failure(CompletableFuture<?> future) {
        ExecutionException failed =
                assertThrows(
                        ExecutionException.class,
                        () -> future.get(WAIT.toSeconds(), TimeUnit.SECONDS));
        Throwable error = failed.getCause();
        while (error instanceof CompletionException) error = error.getCause();
        return assertInstanceOf(ZLinkFrameworkException.class, error);
    }

    private static ZLinkAuthoritySnapshot snapshot(
            ZLinkLocationRepository repository, String spotId) throws Exception {
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repository
                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS));
    }

    private static void assertOrdered(List<String> events, List<String> expected) {
        int previous = -1;
        for (String event : expected) {
            int index = events.indexOf(event);
            assertTrue(index > previous, "missing or unordered " + event + ": " + events);
            previous = index;
        }
    }

    private static void awaitHostState(
            ZLinkFrameworkRuntime runtime,
            ZLinkFrameworkRuntimeState expected,
            CompletionStage<?> operation)
            throws Exception {
        CompletableFuture<Void> reached =
                observeUntil(runtime.observe(), status -> status.state() == expected, null);
        try {
            CompletableFuture.anyOf(reached, operation.toCompletableFuture())
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertTrue(
                    reached.isDone(),
                    "Host operation completed before "
                            + expected
                            + ": "
                            + operation.toCompletableFuture().getNow(null));
            reached.get();
        } finally {
            reached.cancel(false);
        }
    }

    private static <T> CompletableFuture<Void> observeUntil(
            Flow.Publisher<systems.zlink.framework.monitoring.ZLinkObservedStatus<T>> publisher,
            java.util.function.Predicate<T> accepted,
            @Nullable BiConsumer<T, Boolean> observed) {
        CompletableFuture<Void> reached = new CompletableFuture<>();
        reached.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS);
        publisher.subscribe(
                new Flow.Subscriber<>() {
                    public void onSubscribe(Flow.Subscription subscription) {
                        reached.whenComplete((ignored, error) -> subscription.cancel());
                        subscription.request(Long.MAX_VALUE);
                    }

                    public void onNext(
                            systems.zlink.framework.monitoring.ZLinkObservedStatus<T> value) {
                        boolean matched = accepted.test(value.status());
                        if (observed != null) observed.accept(value.status(), matched);
                        if (matched) reached.complete(null);
                    }

                    public void onError(Throwable error) {
                        reached.completeExceptionally(error);
                    }

                    public void onComplete() {
                        if (!reached.isDone())
                            reached.completeExceptionally(
                                    new AssertionError(
                                            "Status observation completed before its condition"));
                    }
                });
        return reached;
    }

    private static String peerReadinessTrace(
            long targetStartStartedAt,
            long targetStartCompletedAt,
            long sourceReadyFirstObservedAt,
            long targetReadyFirstObservedAt,
            @Nullable ZLinkMeshNodeSnapshot sourceLast,
            @Nullable ZLinkMeshNodeSnapshot targetLast) {
        return "target readiness timeline (elapsed ms from target start call): start="
                + (targetStartStartedAt == Long.MIN_VALUE ? "not started" : "0")
                + ", startReturned="
                + (targetStartCompletedAt == Long.MIN_VALUE
                        ? "not observed"
                        : TimeUnit.NANOSECONDS.toMillis(
                                targetStartCompletedAt - targetStartStartedAt))
                + ", sourceReadyPeerFirstObserved="
                + (sourceReadyFirstObservedAt == Long.MIN_VALUE
                        ? "not observed"
                        : TimeUnit.NANOSECONDS.toMillis(
                                sourceReadyFirstObservedAt - targetStartStartedAt))
                + ", targetReadyPeerFirstObserved="
                + (targetReadyFirstObservedAt == Long.MIN_VALUE
                        ? "not observed"
                        : TimeUnit.NANOSECONDS.toMillis(
                                targetReadyFirstObservedAt - targetStartStartedAt))
                + "; sourceLastPeerState="
                + (sourceLast == null
                        ? "not observed"
                        : sourceLast.state()
                                + ", isReady="
                                + sourceLast.isReady()
                                + ", readyPeerCount="
                                + sourceLast.readyPeerCount()
                                + ", peers="
                                + sourceLast.peers())
                + "; targetLastPeerState="
                + (targetLast == null
                        ? "not observed"
                        : targetLast.state()
                                + ", isReady="
                                + targetLast.isReady()
                                + ", readyPeerCount="
                                + targetLast.readyPeerCount()
                                + ", peers="
                                + targetLast.peers());
    }

    public record InitialProbe(String value) {
        public InitialProbe() {
            this("initial");
        }
    }

    public record PendingProbe(String value) {
        public PendingProbe() {
            this("pending");
        }
    }

    public record CloseProbe(String value) {
        public CloseProbe() {
            this("close");
        }
    }

    public record Reply(long generation, @Nullable String restored) {}

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;
        final Observation observation = current;
        private String restored;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }

        public void configure() {
            observation.configureGenerations.add(context.objectGeneration());
            if (observation.failConfigure && !observation.initializations.isEmpty()) {
                throw new IllegalStateException("reincarnation configure failure");
            }
            context.handlers().addPacket(InitialHandler.class);
            context.handlers().addPacket(PendingHandler.class);
            context.handlers().addPacket(CloseHandler.class);
        }

        public CompletionStage<Void> onInitialize() {
            observation.initializations.add(context.objectGeneration());
            if (observation.initializations.size() > 1) {
                if (observation.failInitialization)
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("reincarnation initialization failure"));
                observation.events.add("newIncarnationInitialized");
                restored = observation.durableState;
                observation.events.add("storedStateRestored");
                observation.reincarnationEntered.complete(null);
                return observation.reincarnationRelease;
            }
            if (observation.initializations.size() == 1) {
                return context.addTimer(
                                UNEXECUTED_TIMER_NAME,
                                UNEXECUTED_TIMER_PERIOD,
                                TimerHandler.class,
                                null)
                        .thenAccept(timer -> observation.oldTimer = timer);
            }
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            observation.closingDeadline = closing.deadline();
            observation.closingCalls.incrementAndGet();
            observation.events.add("onClosing");
            observation.closingEntered.complete(null);
            return observation.closingRelease;
        }
    }

    public static final class InitialHandler
            implements ZLinkSpotRequestHandler<Instance, InitialProbe, Reply>, AutoCloseable {
        private final Observation observation = current;

        public CompletionStage<Reply> handle(Instance spot, InitialProbe request) {
            spot.observation.durableState = "durable-state";
            spot.observation.initialHandlerEntered.complete(null);
            if (!spot.observation.queuedBeforeClose)
                return CompletableFuture.completedFuture(
                        new Reply(spot.context.objectGeneration(), null));
            return spot.observation.activeRelease.thenApply(
                    ignored -> {
                        ZLinkInstanceSpotCloseConformanceTest.close(spot);
                        return new Reply(spot.context.objectGeneration(), null);
                    });
        }

        public void close() {
            observation.events.add("localResourcesReleased");
        }
    }

    public static final class PendingHandler
            implements ZLinkSpotRequestHandler<Instance, PendingProbe, Reply> {
        public CompletionStage<Reply> handle(Instance spot, PendingProbe request) {
            spot.observation.pendingGenerations.add(spot.context.objectGeneration());
            spot.observation.events.add("pendingIntentMessagesExecuted");
            if (request.value().equals("close"))
                spot.observation.successorClose = spot.context.close().toCompletableFuture();
            return CompletableFuture.completedFuture(
                    new Reply(spot.context.objectGeneration(), spot.restored));
        }
    }

    public static final class CloseHandler implements ZLinkSpotPacketHandler<Instance, CloseProbe> {
        public CompletionStage<Void> handle(Instance spot, CloseProbe request) {
            close(spot);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TimerHandler {
        public CompletionStage<Void> handle(Instance spot, ZLinkTimerTick tick) {
            spot.observation.timerCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    private static void close(Instance spot) {
        spot.context
                .close()
                .whenComplete(
                        (closed, error) -> {
                            if (error == null) spot.observation.closeResult.complete(closed);
                            else spot.observation.closeResult.completeExceptionally(error);
                        });
    }

    private static void addRelocationHold(
            systems.zlink.framework.configuration.ZLinkMeshObjectServerBuilder objects) {
        objects.addSpotFactory(
                RELOCATION_HOLD_TYPE,
                RelocationHold.class,
                factory -> {
                    factory.executionMode(
                            systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode
                                    .SPOT_WIDE);
                    factory.relocationCoordinationMode(
                            systems.zlink.framework.configuration
                                    .ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED);
                    factory.recreateOnRelocation();
                });
    }

    public static final class RelocationHold implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;
        private final Observation observation = current;

        public RelocationHold(ZLinkSpotContext context) {
            this.context = context;
        }

        public ZLinkSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addHandler(RelocationHoldHandler.class);
        }

        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            return observation.hostCloseRelease;
        }

        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RelocationHoldHandler
            implements ZLinkSpotRequestHandler<RelocationHold, InitialProbe, Reply> {
        public CompletionStage<Reply> handle(RelocationHold spot, InitialProbe request) {
            return CompletableFuture.completedFuture(new Reply(0, null));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class Observation {
        final boolean failInitialization;
        boolean failConfigure;
        final boolean queuedBeforeClose;
        final List<Long> initializations = new CopyOnWriteArrayList<>();
        final List<Long> configureGenerations = new CopyOnWriteArrayList<>();
        final List<Long> pendingGenerations = new CopyOnWriteArrayList<>();
        final List<String> events = new CopyOnWriteArrayList<>();
        volatile java.time.Instant closingDeadline;
        final AtomicInteger closingCalls = new AtomicInteger();
        final AtomicInteger terminals = new AtomicInteger();
        final AtomicInteger timerCalls = new AtomicInteger();
        final CompletableFuture<Void> initialHandlerEntered = new CompletableFuture<>();
        final CompletableFuture<Void> activeRelease = new CompletableFuture<>();
        final CompletableFuture<Void> closingEntered = new CompletableFuture<>();
        final CompletableFuture<Void> closingRelease = new CompletableFuture<>();
        CompletableFuture<Void> hostCloseRelease = CompletableFuture.completedFuture(null);
        final CompletableFuture<Void> reincarnationEntered = new CompletableFuture<>();
        volatile CompletableFuture<Void> reincarnationRelease =
                CompletableFuture.completedFuture(null);
        final CompletableFuture<Boolean> closeResult = new CompletableFuture<>();
        volatile CompletableFuture<Boolean> successorClose;
        volatile String durableState;
        volatile ZLinkTimer oldTimer;
        volatile long deletedGeneration;
        volatile long reincarnatedGeneration;
        volatile long reincarnatedOwnerGeneration;

        Observation(boolean failing, boolean queued) {
            failInitialization = failing;
            queuedBeforeClose = queued;
        }
    }

    private static final class ObservedStore implements ZLinkLocationStore {
        final ZLinkInMemoryProviderLocationStore inner = new ZLinkInMemoryProviderLocationStore();
        private final String spotId;
        private final Observation observation;
        private long originalGeneration;
        private long lastGeneration;
        final AtomicInteger missingPlacementAttempts = new AtomicInteger();
        final AtomicBoolean changeCapacityBeforeReady = new AtomicBoolean();

        /** One authority read answered with an earlier record, as a caller's racing read. */
        final java.util.concurrent.atomic.AtomicReference<ZLinkStoreReadResult> staleAuthorityRead =
                new java.util.concurrent.atomic.AtomicReference<>();

        private volatile ZLinkStoreKey authorityKey;

        /**
         * When set, the authority Delete waits for it after completing {@link #deleteRequested}.
         */
        volatile CompletableFuture<Void> deleteHold;

        final CompletableFuture<Void> deleteRequested = new CompletableFuture<>();

        ObservedStore(String spotId, Observation observation) {
            this.spotId = spotId;
            this.observation = observation;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (authority(key)) {
                authorityKey = key;
                ZLinkStoreReadResult stale = staleAuthorityRead.getAndSet(null);
                if (stale != null) return CompletableFuture.completedFuture(stale);
            }
            return inner.read(key, cancellation);
        }

        ZLinkStoreReadResult currentAuthority() throws Exception {
            return inner.read(authorityKey, () -> false)
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (request.conditions().stream()
                    .anyMatch(
                            condition ->
                                    condition instanceof ZLinkStoreMissingCondition missing
                                            && authority(missing.key())))
                missingPlacementAttempts.incrementAndGet();
            boolean put =
                    request.mutations().stream()
                            .anyMatch(
                                    item ->
                                            item instanceof ZLinkStorePut write
                                                    && authority(write.key()));
            boolean delete =
                    request.mutations().stream()
                            .anyMatch(
                                    item ->
                                            item instanceof ZLinkStoreDelete write
                                                    && authority(write.key()));
            var activeCapacity =
                    request.mutations().stream()
                            .filter(ZLinkStoreAdd.class::isInstance)
                            .map(ZLinkStoreAdd.class::cast)
                            .filter(
                                    add ->
                                            add.key().value().endsWith("\0spots\0active")
                                                    && add.delta() == 1)
                            .findFirst();
            boolean concurrentCapacityChange =
                    put
                            && activeCapacity.isPresent()
                            && changeCapacityBeforeReady.compareAndSet(true, false);
            CompletableFuture<Void> hold = delete ? deleteHold : null;
            CompletionStage<Void> admitted = CompletableFuture.completedFuture(null);
            if (hold != null) {
                deleteRequested.complete(null);
                admitted = hold;
            }
            if (concurrentCapacityChange) {
                admitted =
                        inner.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(), List.of(activeCapacity.orElseThrow())),
                                        cancellation)
                                .thenAccept(
                                        result ->
                                                assertInstanceOf(
                                                        ZLinkStoreWriteApplied.class, result));
            }
            return admitted.thenCompose(ignored -> inner.write(request, cancellation))
                    .thenCompose(
                            result -> {
                                if (concurrentCapacityChange)
                                    assertInstanceOf(ZLinkStoreWriteApplied.class, result);
                                if (!(result instanceof ZLinkStoreWriteApplied))
                                    return CompletableFuture.completedFuture(result);
                                if (delete) {
                                    observation.deletedGeneration = lastGeneration;
                                    observation.events.add(
                                            lastGeneration == originalGeneration
                                                    ? "authorityReleased"
                                                    : "newGenerationDeleted");
                                }
                                if (!put) return CompletableFuture.completedFuture(result);
                                return new ZLinkProviderLocationRepository(inner)
                                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                                        .thenApply(
                                                read -> {
                                                    if (read
                                                            instanceof
                                                            ZLinkAuthoritySnapshot snapshot) {
                                                        var payload =
                                                                new ZLinkServiceAuthorityPayloadCodec()
                                                                        .decode(snapshot.payload());
                                                        if (payload.isPresent()
                                                                && payload.orElseThrow().state()
                                                                        == ZLinkServiceAuthorityPayloadCodec
                                                                                .State.CLOSING) {
                                                            observation.events.add(
                                                                    "closingCommitted");
                                                        }
                                                        if (originalGeneration == 0)
                                                            originalGeneration =
                                                                    snapshot.objectGeneration();
                                                        if (snapshot.objectGeneration()
                                                                        != originalGeneration
                                                                && snapshot.objectGeneration()
                                                                        != lastGeneration) {
                                                            observation.events.add(
                                                                    "authorityReincarnated");
                                                            observation.reincarnatedGeneration =
                                                                    snapshot.objectGeneration();
                                                            observation
                                                                            .reincarnatedOwnerGeneration =
                                                                    snapshot
                                                                            .authorityOwnerGeneration();
                                                        }
                                                        lastGeneration =
                                                                snapshot.objectGeneration();
                                                    }
                                                    return result;
                                                });
                            });
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }

        private boolean authority(ZLinkStoreKey key) {
            return key.value().startsWith("authority\0") && key.value().endsWith("\0" + spotId);
        }
    }

    private static final class ArrivalLog extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(FLOW_LOGGER);
        private final String spotId;
        final CompletableFuture<String> ownerArrival = new CompletableFuture<>();
        final CompletableFuture<String> secondOwnerArrival = new CompletableFuture<>();
        final CompletableFuture<Void> sendArrival = new CompletableFuture<>();
        final CompletableFuture<String> sendDropped = new CompletableFuture<>();
        final AtomicInteger sendDiagnosticCount = new AtomicInteger();
        final CompletableFuture<Void> missingPlacement = new CompletableFuture<>();
        final AtomicInteger missingPlacementCalls = new AtomicInteger();
        private final java.io.BufferedWriter writer;

        ArrivalLog(String spotId) throws Exception {
            this.spotId = spotId;
            Path path = Path.of("build", spotId + ".flow");
            Files.createDirectories(path.getParent());
            writer = Files.newBufferedWriter(path);
            logger.addHandler(this);
        }

        public void publish(LogRecord record) {
            String line = record.getMessage();
            if (line == null) return;
            record(line);
            Map<String, String> fields = new HashMap<>();
            for (String field : line.split(" ")) {
                int separator = field.indexOf('=');
                if (separator >= 0)
                    fields.put(field.substring(0, separator), field.substring(separator + 1));
            }
            if ("received".equals(fields.get("phase"))
                    && spotId.equals(fields.get("spot"))
                    && PendingProbe.class.getSimpleName().equals(fields.get("packet"))
                    && fields.containsKey("corr")) {
                String correlation = fields.get("corr");
                if (!ownerArrival.complete(correlation)
                        && !Objects.equals(ownerArrival.getNow(null), correlation))
                    secondOwnerArrival.complete(correlation);
            }
            if ("received".equals(fields.get("phase"))
                    && spotId.equals(fields.get("spot"))
                    && "send".equals(fields.get("kind"))
                    && PendingProbe.class.getSimpleName().equals(fields.get("packet"))) {
                sendArrival.complete(null);
            }
            if (line.contains("event_id=zlink.dispatch_error")
                    && spotId.equals(fields.get("spot"))
                    && "send".equals(fields.get("kind"))) {
                sendDiagnosticCount.incrementAndGet();
                sendDropped.complete(line);
            }
            if (spotId.equals(fields.get("spot"))
                    && PendingProbe.class.getSimpleName().equals(fields.get("packet"))
                    && "missing".equals(fields.get("activation_state"))
                    && fields.containsKey("corr")
                    && ownerArrival.isDone()
                    && Objects.equals(ownerArrival.getNow(null), fields.get("corr"))) {
                missingPlacementCalls.incrementAndGet();
                current.events.add("missingPlacement");
                missingPlacement.complete(null);
            }
        }

        void record(String line) {
            try {
                synchronized (writer) {
                    writer.write(line);
                    writer.newLine();
                    writer.flush();
                }
            } catch (java.io.IOException error) {
                throw new java.io.UncheckedIOException(error);
            }
        }

        public void flush() {}

        public void close() {
            logger.removeHandler(this);
            try {
                writer.close();
            } catch (java.io.IOException error) {
                throw new java.io.UncheckedIOException(error);
            }
        }
    }
}
