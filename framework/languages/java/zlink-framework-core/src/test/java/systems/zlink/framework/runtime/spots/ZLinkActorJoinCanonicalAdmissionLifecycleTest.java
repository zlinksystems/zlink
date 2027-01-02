/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotTimerHandler;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerTick;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Canonical inbound Actor Join admission ownership rules: permits and map entries are released on
 * expiry scheduling failure, duplicate admission, and existing prewarm registration, and admission
 * entries without a held permit do not satisfy permit checks.
 */
final class ZLinkActorJoinCanonicalAdmissionLifecycleTest {
    private static final RoutingId SOURCE = RoutingId.from("canon-source");
    private static final RoutingId TARGET = RoutingId.from("canon-target");

    private static final class Fixture implements AutoCloseable {
        final AtomicBoolean failSchedule = new AtomicBoolean();
        final AtomicInteger openedScopes = new AtomicInteger();
        final AtomicInteger closedScopes = new AtomicInteger();
        final ScheduledExecutorService delegate = Executors.newSingleThreadScheduledExecutor();
        final ZLinkFrameworkRuntime runtime;
        final ZLinkSpotRuntime spots;
        final ZLinkActorJoinCanonicalAdapter adapter;
        final Object targetSpot;
        final String meshName = "canon-admit";
        final ZLinkActivationAdmission admission = new ZLinkActivationAdmission(4);

        Fixture() throws Exception {
            var scheduler =
                    (ScheduledExecutorService)
                            Proxy.newProxyInstance(
                                    ScheduledExecutorService.class.getClassLoader(),
                                    new Class<?>[] {ScheduledExecutorService.class},
                                    (proxy, method, args) -> {
                                        if ("schedule".equals(method.getName())
                                                && failSchedule.get()) {
                                            throw new RejectedExecutionException("timer closed");
                                        }
                                        return method.invoke(delegate, args);
                                    });
            var baseActivator = ZLinkHandlerActivator.reflection();
            ZLinkHandlerActivator activator =
                    new ZLinkHandlerActivator() {
                        @Override
                        public Object create(Class<?> handlerType) {
                            return baseActivator.create(handlerType);
                        }

                        @Override
                        public Object findService(Class<?> serviceType) {
                            return baseActivator.findService(serviceType);
                        }

                        @Override
                        public void prepare(Class<?> handlerType) {
                            baseActivator.prepare(handlerType);
                        }

                        @Override
                        public PreparedConstruction prepareConstruction(
                                Class<?> handlerType, java.util.Set<Class<?>> runtimeServices) {
                            return baseActivator.prepareConstruction(handlerType, runtimeServices);
                        }

                        @Override
                        public boolean isServiceAvailable(
                                java.lang.reflect.Constructor<?> constructor, int parameterIndex) {
                            return baseActivator.isServiceAvailable(constructor, parameterIndex);
                        }

                        @Override
                        public void destroy(Object instance) {
                            baseActivator.destroy(instance);
                        }

                        @Override
                        public Activation openActivation() {
                            openedScopes.incrementAndGet();
                            var inner = baseActivator.openActivation();
                            return new Activation() {
                                @Override
                                public Object create(Class<?> handlerType) {
                                    return inner.create(handlerType);
                                }

                                @Override
                                public void destroy(Object instance) {
                                    inner.destroy(instance);
                                }

                                @Override
                                public void close() {
                                    closedScopes.incrementAndGet();
                                    inner.close();
                                }
                            };
                        }
                    };
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new ZLinkInMemoryLocationRepository());
            var node = options.addRouteMesh(meshName);
            node.listen("inproc://canon-admit-" + UUID.randomUUID()).setRoutingId(TARGET);
            var objects = node.objects().server();
            objects.addEntrySpot(Lobby.class);
            objects.addSpotFactory(
                    "discard-spot", DiscardSpot.class, f -> f.recreateOnRelocation());
            objects.addActorFactory(
                    "actor", Player.class, PlayerFactory.class, f -> f.recreateOnRelocation());
            var construction =
                    new ZLinkFrameworkRuntimeTestAccess.Construction().spotTimerExecutor(scheduler);
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            activator,
                            null,
                            construction);
            if (!runtime.isReady()) {
                assertTrue(
                        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS));
            }
            spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            adapter =
                    new ZLinkActorJoinCanonicalAdapter(
                            ZLinkFrameworkRuntimeTestAccess.actors(runtime), spots);
            targetSpot = spots.spotLifecycle().firstEntrySpot();
        }

        ZLinkActorJoinRelocationPort.CanonicalAdmission canonicalAdmission(
                UUID id, byte[] rawRequest) {
            return new ZLinkActorJoinRelocationPort.CanonicalAdmission(
                    id,
                    "actor-1",
                    "actor",
                    7L,
                    SOURCE,
                    1L,
                    2L,
                    3L,
                    "entry",
                    1L,
                    TARGET,
                    1L,
                    2L,
                    3L,
                    targetSpot,
                    actor -> CompletableFuture.completedFuture(null),
                    "application/octet-stream",
                    rawRequest,
                    Instant.now().plusSeconds(30));
        }

        ZLinkActorJoinRelocationPort.CanonicalAdmission canonicalAdmission(UUID id) {
            return canonicalAdmission(id, new byte[0]);
        }

        ZLinkSpotRetireControl.StageRequest recoveryStageRequest(
                UUID id, ZLinkActorJoinOperationId operationId, byte[] rawRequest)
                throws Exception {
            var recovery =
                    new ZLinkActorJoinRecoveryCodec.Recovery(
                            "actor-1",
                            "actor",
                            id,
                            "source-spot",
                            SOURCE,
                            7L,
                            2L,
                            1L,
                            3L,
                            ZLinkActorJoinRecoveryCodec.RECREATE_CONTENT_TYPE,
                            "application/octet-stream",
                            rawRequest,
                            "entry",
                            TARGET,
                            1L,
                            1L,
                            2L,
                            2L,
                            new ZLinkActorJoinRecoveryCodec.Coordinator(
                                    "source-owner", 3L, SOURCE, 1L, "1"),
                            operationId,
                            null,
                            new byte[0],
                            true);
            var writer =
                    new ZLinkServiceRelocationEnvelopeCodec.Writer(
                            ServiceWireV1.RelocationId.newBuilder()
                                    .setHigh(id.getMostSignificantBits())
                                    .setLow(id.getLeastSignificantBits())
                                    .build(),
                            ServiceWireV1.RelocationObjectIdentity.newBuilder()
                                    .setCase1(
                                            ServiceWireV1.RelocationObjectIdentity.Case1
                                                    .newBuilder()
                                                    .setActorId("actor-1")
                                                    .setActorObjectGeneration(7L)
                                                    .setExpectedAuthorityOwnerGeneration(2L))
                                    .build(),
                            1);
            writer.writeApplicationState(1, false, null);
            writer.writeSavedWork(1, 1, ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery));
            var payload = ZLinkRelocationStreamFixture.receive(writer.finish());
            return new ZLinkSpotRetireControl.StageRequest(
                    new ZLinkSpotRetireControl.Fence(id, 1),
                    SOURCE,
                    1L,
                    "source-owner",
                    3L,
                    TARGET,
                    1L,
                    "target-owner",
                    3L,
                    meshName,
                    "entry",
                    "actor",
                    false,
                    true,
                    payload,
                    List.of(
                            new ZLinkSpotRetireControl.ParticipantFence(
                                    ZLinkAuthorityKeyCodec.actor("actor-1"),
                                    systems.zlink.framework.locations.ZLinkPlacementObjectKind.ACTOR
                                            .value(),
                                    "actor-1",
                                    "actor",
                                    true,
                                    7L,
                                    2L)),
                    List.of());
        }

        ZLinkActorJoinRelocationPort.Admission legacyAdmission(UUID id) {
            return new ZLinkActorJoinRelocationPort.Admission(
                    id,
                    new ZLinkActorJoinOperationId(1L, 2L),
                    "actor-1",
                    "actor",
                    7L,
                    "entry",
                    targetSpot,
                    actor -> CompletableFuture.completedFuture(null),
                    ZLinkMessage.empty(),
                    Instant.now().plusSeconds(30),
                    true);
        }

        void runOnSpotExecution(Runnable work) {
            var line = SpotDispatchLine.from(targetSpot);
            var done = new CompletableFuture<Void>();
            line.postLifecycle(
                    () -> {
                        try {
                            work.run();
                            done.complete(null);
                        } catch (Throwable failure) {
                            done.completeExceptionally(failure);
                        }
                        return CompletableFuture.completedFuture(null);
                    });
            done.join();
        }

        @Override
        public void close() {
            failSchedule.set(false);
            try {
                runtime.close();
            } finally {
                delegate.shutdownNow();
            }
        }
    }

    @Test
    void expirySchedulingFailureReleasesPermitAndMaps() throws Exception {
        try (var fixture = new Fixture()) {
            UUID id = UUID.randomUUID();
            var permit = fixture.admission.acquire("canonical");
            fixture.failSchedule.set(true);

            fixture.runOnSpotExecution(
                    () -> {
                        assertThrows(
                                RejectedExecutionException.class,
                                () ->
                                        fixture.adapter.admitCanonical(
                                                fixture.canonicalAdmission(id), permit));
                        permit.closeIfUntransferred();
                    });

            assertFalse(permit.isHeld());
            assertEquals(0, fixture.admission.snapshot().active());
            assertEquals(0, fixture.adapter.canonicalAdmissionCountForTest());
            assertTrue(fixture.adapter.isPrewarmEmpty());
        }
    }

    @Test
    void duplicateCanonicalAdmissionClosesOnlyTheSecondPermit() throws Exception {
        try (var fixture = new Fixture()) {
            UUID id = UUID.randomUUID();
            var request = fixture.canonicalAdmission(id);
            var firstPermit = fixture.admission.acquire("first");
            var secondPermit = fixture.admission.acquire("second");

            fixture.runOnSpotExecution(
                    () -> {
                        fixture.adapter.admitCanonical(request, firstPermit);
                        firstPermit.closeIfUntransferred();
                        fixture.adapter.admitCanonical(request, secondPermit);
                        secondPermit.closeIfUntransferred();
                    });

            assertTrue(firstPermit.isHeld());
            assertFalse(secondPermit.isHeld());
            assertEquals(1, fixture.admission.snapshot().active());
            assertEquals(1, fixture.adapter.canonicalAdmissionCountForTest());
            assertTrue(fixture.adapter.hasAdmissionPermit(id));
        }
    }

    @Test
    void existingPrewarmRegistrationLeavesNewPermitAndCanonicalMapClean() throws Exception {
        try (var fixture = new Fixture()) {
            UUID id = UUID.randomUUID();
            var permit = fixture.admission.acquire("canonical");

            fixture.runOnSpotExecution(
                    () -> {
                        fixture.adapter.admit(fixture.legacyAdmission(id));
                        fixture.adapter.admitCanonical(fixture.canonicalAdmission(id), permit);
                        permit.closeIfUntransferred();
                    });

            assertFalse(permit.isHeld());
            assertEquals(0, fixture.admission.snapshot().active());
            assertEquals(0, fixture.adapter.canonicalAdmissionCountForTest());
            assertFalse(fixture.adapter.hasAdmissionPermit(id));
        }
    }

    @Test
    void claimRecoveryDoesNotResurrectReleasedAttempt() throws Exception {
        try (var fixture = new Fixture()) {
            UUID id = UUID.randomUUID();
            var firstRequest = new byte[] {1};
            var permit = fixture.admission.acquire("first");
            fixture.runOnSpotExecution(
                    () -> {
                        fixture.adapter.admitCanonical(
                                fixture.canonicalAdmission(id, firstRequest), permit);
                        permit.closeIfUntransferred();
                    });
            var stageRequest =
                    fixture.recoveryStageRequest(
                            id, new ZLinkActorJoinOperationId(1L, 10L), firstRequest);

            var failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    fixture.adapter.claimRecovery(
                                            stageRequest,
                                            () ->
                                                    fixture.adapter
                                                            .discardTargetJoins(fixture.targetSpot)
                                                            .toCompletableFuture()
                                                            .join()));

            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failure.kind());
            assertEquals(0, fixture.adapter.canonicalAdmissionCountForTest());
            assertEquals(0, fixture.adapter.admissionCountForTest());
            assertEquals(0, fixture.admission.snapshot().active());
            assertTrue(fixture.adapter.isPrewarmEmpty());
        }
    }

    @Test
    void claimRecoveryKeepsNewAttemptWithSameRelocationId() throws Exception {
        try (var fixture = new Fixture()) {
            UUID id = UUID.randomUUID();
            var firstRequest = new byte[] {1};
            var secondRequest = new byte[] {2};
            var firstPermit = fixture.admission.acquire("first");
            var secondPermit = fixture.admission.acquire("second");
            fixture.runOnSpotExecution(
                    () -> {
                        fixture.adapter.admitCanonical(
                                fixture.canonicalAdmission(id, firstRequest), firstPermit);
                        firstPermit.closeIfUntransferred();
                    });
            var firstStage =
                    fixture.recoveryStageRequest(
                            id, new ZLinkActorJoinOperationId(1L, 10L), firstRequest);
            var secondStage =
                    fixture.recoveryStageRequest(
                            id, new ZLinkActorJoinOperationId(1L, 11L), secondRequest);

            var staleFailure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    fixture.adapter.claimRecovery(
                                            firstStage,
                                            () -> {
                                                fixture.adapter
                                                        .discardTargetJoins(fixture.targetSpot)
                                                        .toCompletableFuture()
                                                        .join();
                                                fixture.runOnSpotExecution(
                                                        () -> {
                                                            fixture.adapter.admitCanonical(
                                                                    fixture.canonicalAdmission(
                                                                            id, secondRequest),
                                                                    secondPermit);
                                                            secondPermit.closeIfUntransferred();
                                                        });
                                            }));

            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, staleFailure.kind());
            assertEquals(1, fixture.adapter.canonicalAdmissionCountForTest());
            assertEquals(0, fixture.adapter.admissionCountForTest());
            assertEquals(1, fixture.admission.snapshot().active());
            assertTrue(fixture.adapter.hasAdmissionPermit(id));

            assertTrue(fixture.adapter.claimRecovery(secondStage));
            assertEquals(1, fixture.adapter.canonicalAdmissionCountForTest());
            assertEquals(1, fixture.adapter.admissionCountForTest());
            assertTrue(fixture.adapter.hasAdmissionPermit(id));
            fixture.adapter.discardTargetJoins(fixture.targetSpot).toCompletableFuture().join();
            assertEquals(0, fixture.adapter.canonicalAdmissionCountForTest());
            assertEquals(0, fixture.adapter.admissionCountForTest());
            assertEquals(0, fixture.admission.snapshot().active());
        }
    }

    @Test
    void discardReservedPreparedUserSpotSkipsOnClosingAndClosesTimersScopeAndSpotCount()
            throws Exception {
        DiscardSpot.closingCalls.set(0);
        DiscardSpot.handlerClosed.set(0);
        DiscardSpot.ticked = new CompletableFuture<>();
        DiscardSpot.registeredTimer.set(null);
        try (var metrics = ZLinkRuntimeMetricProbe.install();
                var fixture = new Fixture()) {
            var lifecycle = fixture.spots.spotLifecycle();
            int scopesBefore = fixture.openedScopes.get();
            int closedBefore = fixture.closedScopes.get();
            int spotsBefore = lifecycle.userSpotCount();

            var prepared =
                    lifecycle
                            .prepareReserved(
                                    fixture.meshName,
                                    DiscardSpot.class,
                                    "discard-prepared-spot",
                                    1L,
                                    ZLinkMessage.empty())
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            var userSpotTags =
                    java.util.Map.of(
                            ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                            fixture.meshName,
                            ZLinkRuntimeMetrics.Tag.SPOT_KIND.wire(),
                            ZLinkRuntimeMetrics.SpotKind.USER.wire());
            var timer = DiscardSpot.registeredTimer.get();
            assertTrue(timer != null, "onInitialize must register a timer");
            int openedScopes = fixture.openedScopes.get() - scopesBefore;
            assertTrue(openedScopes > 0, "timer handler must open a handler scope");

            var committed =
                    ZLinkLocationRuntimeTestAccess.committed(
                            ZLinkAuthorityKeyCodec.spot(prepared.spotId()),
                            new ZLinkLocationOwnerToken("discard-owner", 1L));
            lifecycle
                    .publishReserved(prepared, committed)
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            DiscardSpot.ticked.get(10, TimeUnit.SECONDS);
            assertEquals(spotsBefore + 1, lifecycle.userSpotCount());
            assertEquals(
                    1L,
                    metrics.observable(
                            ZLinkRuntimeMetrics.Metric.SPOT_COUNT.metricName(), userSpotTags));

            lifecycle.discardReserved(prepared).toCompletableFuture().get(10, TimeUnit.SECONDS);

            assertEquals(0, DiscardSpot.closingCalls.get(), "onClosing must not run on discard");
            assertTrue(timer.isDisposed(), "registered timer must be disposed on discard");
            assertEquals(
                    1,
                    DiscardSpot.handlerClosed.get(),
                    "timer handler AutoCloseable must close on discard");
            assertEquals(
                    closedBefore + openedScopes,
                    fixture.closedScopes.get(),
                    "handler activation scopes must close on discard");
            assertEquals(spotsBefore, lifecycle.userSpotCount());
            assertFalse(lifecycle.hasUserSpot("discard-prepared-spot"));
            assertEquals(
                    0L,
                    metrics.observable(
                            ZLinkRuntimeMetrics.Metric.SPOT_COUNT.metricName(), userSpotTags));
            metrics.assertContractLabels();
        }
    }

    public record DiscardSpot(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        static final AtomicInteger closingCalls = new AtomicInteger();
        static final AtomicInteger handlerClosed = new AtomicInteger();
        static volatile CompletableFuture<Void> ticked = new CompletableFuture<>();
        static final AtomicReference<ZLinkTimer> registeredTimer = new AtomicReference<>();

        @Override
        public CompletionStage<Void> onInitialize() {
            return context.addTimer(
                            "discard-timer", Duration.ofMillis(10), DiscardTimerHandler.class, null)
                    .thenAccept(registeredTimer::set);
        }

        @Override
        public CompletionStage<Void> onClosing() {
            closingCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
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

    public static final class DiscardTimerHandler
            implements ZLinkSpotTimerHandler<DiscardSpot>, AutoCloseable {
        @Override
        public CompletionStage<Void> handle(DiscardSpot spot, ZLinkTimerTick tick) {
            DiscardSpot.ticked.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            DiscardSpot.handlerClosed.incrementAndGet();
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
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

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }
}
