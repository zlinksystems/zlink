/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.WAIT;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.await;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateCall;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorGetOrCreateCall;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderDescriptorRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkTimerAdmissionTestRuntime;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateCall;
import systems.zlink.framework.spots.ZLinkSpotGetOrCreateCall;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Verifies creation admission error kinds, ordering, Store/factory avoidance, cross-node target
 * behavior, and Instance Spot placement while a host relocates, is relocated, or drains (spec
 * 05-host-relocation-flow §7, §15, §17; 01-location-runtime §7; 07-framework-error-model §2, §5,
 * §6).
 */
final class ZLinkCreationAdmissionErrorKindTest {
    private static final String MESH = "create-kind-mesh";
    private static final RoutingId SOURCE = RoutingId.from("create-kind-source");
    private static final RoutingId TARGET = RoutingId.from("create-kind-target");
    private static final String ANCHOR = "create-kind-anchor";
    private static final String EXISTING_ACTOR = "create-kind-existing-actor";
    private static final String EXISTING_SPOT = "create-kind-existing-spot";
    private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();
    private static final Map<RoutingId, AtomicInteger> ACTOR_FACTORY_CALLS =
            new ConcurrentHashMap<>();
    private static final Map<RoutingId, AtomicInteger> SPOT_FACTORY_CALLS =
            new ConcurrentHashMap<>();
    private static final Map<RoutingId, AtomicInteger> INSTANCE_FACTORY_CALLS =
            new ConcurrentHashMap<>();

    enum HostState {
        RELOCATING(ZLinkFrameworkErrorKind.UNAVAILABLE),
        RELOCATED(ZLinkFrameworkErrorKind.UNAVAILABLE),
        DRAINING(ZLinkFrameworkErrorKind.SHUTTING_DOWN);

        final ZLinkFrameworkErrorKind expectedKind;

        HostState(ZLinkFrameworkErrorKind expectedKind) {
            this.expectedKind = expectedKind;
        }
    }

    enum ObjectKind {
        ACTOR,
        USER_SPOT
    }

    enum Operation {
        CREATE_NEW,
        GET_OR_CREATE_NEW,
        GET_OR_CREATE_EXISTING
    }

    static Stream<Arguments> matrix() {
        return Stream.of(HostState.values())
                .flatMap(
                        state ->
                                Stream.of(ObjectKind.values())
                                        .flatMap(
                                                object ->
                                                        Stream.of(Operation.values())
                                                                .map(
                                                                        op ->
                                                                                Arguments.of(
                                                                                        state,
                                                                                        object,
                                                                                        op))));
    }

    static Stream<Arguments> objectOps() {
        return Stream.of(ObjectKind.values())
                .flatMap(
                        object ->
                                Stream.of(Operation.values()).map(op -> Arguments.of(object, op)));
    }

    @AfterEach
    void cleanup() {
        GATES.values().forEach(gate -> gate.release.complete(null));
        GATES.clear();
        ACTOR_FACTORY_CALLS.clear();
        SPOT_FACTORY_CALLS.clear();
        INSTANCE_FACTORY_CALLS.clear();
    }

    @ParameterizedTest
    @MethodSource("matrix")
    void localCreationRefusesBeforeStoreAndFactoryWithExpectedKind(
            HostState state, ObjectKind object, Operation op) throws Exception {
        try (var hosts = new Fixture(false)) {
            hosts.seedExistingOnSource();
            var release = enterState(hosts, state);
            try {
                assertRefusedBeforeStoreAndFactory(
                        hosts,
                        state.expectedKind,
                        object,
                        op,
                        "new-" + state + "-" + object + "-" + op);
            } finally {
                release.run();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("objectOps")
    void servingHostWithClosedRelocationPlacementReportsUnavailable(ObjectKind object, Operation op)
            throws Exception {
        try (var hosts = new Fixture(false)) {
            hosts.seedExistingOnSource();
            await(ZLinkFrameworkRuntimeTestAccess.actors(hosts.source).beginRelocation());
            await(ZLinkFrameworkRuntimeTestAccess.spots(hosts.source).beginRelocation());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.status().state());

            assertRefusedBeforeStoreAndFactory(
                    hosts,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    object,
                    op,
                    "closed-serving-" + object + "-" + op);
        }
    }

    @Test
    void drainingTakesPrecedenceOverRelocating() throws Exception {
        try (var hosts = new Fixture(false)) {
            hosts.seedExistingOnSource();
            var relocatingPublish = hosts.holdRelocatingPublish();
            var relocation = hosts.relocate(WAIT);
            await(relocatingPublish.entered);
            assertEquals(ZLinkFrameworkRuntimeState.RELOCATING, hosts.source.status().state());

            var closingGate = gate("closing:" + ANCHOR);
            var shutdown = hosts.source.shutdown(WAIT);
            relocatingPublish.release.complete(null);
            await(closingGate.entered);
            assertEquals(ZLinkFrameworkRuntimeState.DRAINING, hosts.source.status().state());
            try {
                for (var object : ObjectKind.values()) {
                    for (var op : Operation.values()) {
                        assertRefusedBeforeStoreAndFactory(
                                hosts,
                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                object,
                                op,
                                "overlap-" + object + "-" + op);
                    }
                }
            } finally {
                closingGate.release.complete(null);
                relocation.toCompletableFuture().handle((ignored, error) -> null).join();
                await(shutdown);
            }
        }
    }

    @Test
    void directRuntimeDrainAndCloseTakePrecedenceOverRelocation() throws Exception {
        try (var hosts = new Fixture(false)) {
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(hosts.source);
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(hosts.source);
            await(actors.beginRelocation());
            await(spots.beginRelocation());

            actors.beginDrain();
            spots.beginClose();

            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .actorManager()
                                                    .create("direct-a", "actor")
                                                    .submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .actorManager()
                                                    .getOrCreate("direct-ag", "actor")
                                                    .submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    awaitFailedStage(() -> hosts.source.spotManager().create("spot-wide").submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .spotManager()
                                                    .getOrCreate("direct-sg", "spot-wide")
                                                    .submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .route()
                                                    .requestToSpot("direct-i", new Touch())
                                                    .instanceSpot("instance")
                                                    .inMesh(MESH)
                                                    .timeout(WAIT)
                                                    .submit(String.class))
                            .kind());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = HostState.class,
            names = {"RELOCATING", "DRAINING"})
    void duplicateSubmitReportsInvalidOperationBeforeAdmissionClosure(HostState state)
            throws Exception {
        try (var hosts = new Fixture(false)) {
            ZLinkActorCreateCall actorCreate =
                    hosts.source.actorManager().create("dup-actor-" + state, "actor");
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(actorCreate.submit()));
            ZLinkActorGetOrCreateCall actorGetOrCreate =
                    hosts.source.actorManager().getOrCreate("dup-actor-gc-" + state, "actor");
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class, await(actorGetOrCreate.submit()));
            ZLinkSpotCreateCall spotCreate = hosts.source.spotManager().create("spot-wide");
            await(spotCreate.submit());
            ZLinkSpotGetOrCreateCall spotGetOrCreate =
                    hosts.source.spotManager().getOrCreate("dup-spot-gc-" + state, "spot-wide");
            await(spotGetOrCreate.submit());

            var release = enterState(hosts, state);
            try {
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        awaitFailedStage(actorCreate::submit).kind());
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        awaitFailedStage(actorGetOrCreate::submit).kind());
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        awaitFailedStage(spotCreate::submit).kind());
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        awaitFailedStage(spotGetOrCreate::submit).kind());
            } finally {
                release.run();
            }
        }
    }

    @Test
    void relocationClosurePrecedesClosedOwnerLeaseAdmission() throws Exception {
        try (var hosts = new Fixture(true)) {
            await(ZLinkFrameworkRuntimeTestAccess.actors(hosts.source).beginRelocation());
            await(ZLinkFrameworkRuntimeTestAccess.spots(hosts.source).beginRelocation());
            ZLinkTimerAdmissionTestRuntime.stall(hosts.sourceLocationRuntime, hosts.sourceClock);
            assertFalse(hosts.sourceLocationRuntime.isOwnerAdmissionOpen());

            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .actorManager()
                                                    .create("lease-a", "actor")
                                                    .submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .actorManager()
                                                    .getOrCreate("lease-ag", "actor")
                                                    .submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    awaitFailedStage(() -> hosts.source.spotManager().create("spot-wide").submit())
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    awaitFailedStage(
                                    () ->
                                            hosts.source
                                                    .spotManager()
                                                    .getOrCreate("lease-sg", "spot-wide")
                                                    .submit())
                            .kind());
        }
    }

    @ParameterizedTest
    @EnumSource(HostState.class)
    void remoteCreateOnNonServingHostDoesNotRunFactoryOrStoreRejected(HostState state)
            throws Exception {
        try (var hosts = new Fixture(false)) {
            var sourceDescriptor = hosts.sourceDescriptor();
            var sourceEntrySpot =
                    ZLinkFrameworkRuntimeTestAccess.spots(hosts.source)
                            .nodesByName()
                            .values()
                            .iterator()
                            .next()
                            .entrySpot();
            var targetMesh = ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.target, MESH);
            String actorId = "remote-actor-" + state;
            var actorAuthorities = new ZLinkActorAuthorityPayloadCodec();
            byte[] actorCreating =
                    actorAuthorities.encode(
                            ZLinkActorAuthorityPayloadCodec.State.CREATING,
                            "actor",
                            actorId,
                            sourceEntrySpot.spotId(),
                            sourceEntrySpot.lifecycleGeneration(),
                            1,
                            sourceDescriptor.ownerId(),
                            sourceDescriptor.leaseGeneration(),
                            MESH,
                            SOURCE,
                            sourceDescriptor.lifecycleGeneration());
            var actorReservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    await(
                                            hosts.targetRepository.reserve(
                                                    new ZLinkObjectReservationRequest(
                                                            ZLinkPlacementObjectKind.ACTOR,
                                                            ZLinkAuthorityKeyCodec.actor(actorId),
                                                            "actor",
                                                            encodeRequest("zlink.actor-create"),
                                                            new ZLinkMeshNodeDescriptorKey(
                                                                    MESH, SOURCE),
                                                            sourceDescriptor.lifecycleGeneration(),
                                                            new ZLinkLocationOwnerToken(
                                                                    sourceDescriptor.ownerId(),
                                                                    sourceDescriptor
                                                                            .leaseGeneration()),
                                                            actorCreating,
                                                            ZLinkPlacementCapacityBundle.actor(1)),
                                                    () -> false)))
                            .reservation();
            var actorFence =
                    new ZLinkServiceM6BWireCodec.ReservationFence(
                            actorReservation.reservationVersion(),
                            actorReservation.storeVersion(),
                            actorReservation.objectGeneration(),
                            actorReservation.authorityOwnerGeneration(),
                            SOURCE,
                            sourceDescriptor.lifecycleGeneration(),
                            sourceDescriptor.ownerId(),
                            sourceDescriptor.leaseGeneration(),
                            1);

            String spotId = "remote-spot-" + state;
            var spotAuthorities = new ZLinkServiceAuthorityPayloadCodec();
            byte[] spotCreating =
                    spotAuthorities.encodeUser(
                            ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                            "spot-wide",
                            spotId,
                            sourceDescriptor.ownerId(),
                            sourceDescriptor.leaseGeneration(),
                            MESH,
                            SOURCE,
                            sourceDescriptor.lifecycleGeneration());
            var spotReservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    await(
                                            hosts.targetRepository.reserve(
                                                    new ZLinkObjectReservationRequest(
                                                            ZLinkPlacementObjectKind.USER_SPOT,
                                                            ZLinkAuthorityKeyCodec.spot(spotId),
                                                            "spot-wide",
                                                            encodeRequest("zlink.user-spot-create"),
                                                            new ZLinkMeshNodeDescriptorKey(
                                                                    MESH, SOURCE),
                                                            sourceDescriptor.lifecycleGeneration(),
                                                            new ZLinkLocationOwnerToken(
                                                                    sourceDescriptor.ownerId(),
                                                                    sourceDescriptor
                                                                            .leaseGeneration()),
                                                            spotCreating,
                                                            ZLinkPlacementCapacityBundle.spot(
                                                                    ZLinkPlacementObjectKind
                                                                            .USER_SPOT,
                                                                    "spot-wide",
                                                                    1)),
                                                    () -> false)))
                            .reservation();
            var spotFence =
                    new ZLinkServiceM6BWireCodec.ReservationFence(
                            spotReservation.reservationVersion(),
                            spotReservation.storeVersion(),
                            spotReservation.objectGeneration(),
                            spotReservation.authorityOwnerGeneration(),
                            SOURCE,
                            sourceDescriptor.lifecycleGeneration(),
                            sourceDescriptor.ownerId(),
                            sourceDescriptor.leaseGeneration(),
                            1);

            var release = enterState(hosts, state);
            try {
                int actorFactoryBefore = actorFactoryCalls(SOURCE);
                int spotFactoryBefore = spotFactoryCalls(SOURCE);

                var actorOp =
                        ZLinkServiceOperationRegistry
                                .<ZLinkInternalMeshNode.ActorCreateResponse>prepareOperation(
                                        ZLinkServiceOperationIds.next());
                var actorResponse =
                        await(
                                targetMesh.requestActorCreate(
                                        SOURCE,
                                        new ZLinkInternalMeshNode.ActorCreateIntent(
                                                actorId,
                                                "actor",
                                                actorFence,
                                                1L,
                                                state.ordinal() + 1L,
                                                System.currentTimeMillis() + WAIT.toMillis()),
                                        WAIT,
                                        actorOp));
                var actorTerminal =
                        new ZLinkServiceM6BWireCodec()
                                .decodeCreationOperationTerminal(
                                        actorResponse.terminalEnvelope(), MESH, SOURCE);
                assertEquals(actorFactoryBefore, actorFactoryCalls(SOURCE));
                if (state == HostState.DRAINING) {
                    assertEquals(RequestResult.TERMINATED.value(), actorTerminal.terminalResult());
                } else {
                    assertEquals(
                            RequestResult.INTERNAL_ERROR.value(), actorTerminal.terminalResult());
                    assertEquals(
                            ServiceWireV1.FrameworkErrorCode
                                    .FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                            actorTerminal.failureCode());
                }
                assertMissingInStore(hosts, ZLinkAuthorityKeyCodec.actor(actorId));
                assertNoRejectedTerminalStored(hosts);

                var spotOp =
                        ZLinkServiceOperationRegistry
                                .<ZLinkInternalMeshNode.UserSpotCreateResponse>prepareOperation(
                                        ZLinkServiceOperationIds.next());
                String spotOutcome;
                try {
                    await(
                            targetMesh.requestUserSpotCreate(
                                    SOURCE,
                                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                                            spotId,
                                            "spot-wide",
                                            spotFence,
                                            System.currentTimeMillis() + WAIT.toMillis()),
                                    WAIT,
                                    spotOp));
                    spotOutcome = "SUCCESS";
                } catch (ExecutionException failure) {
                    var framework =
                            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                    spotOutcome = framework.kind().name();
                }
                assertEquals(spotFactoryBefore, spotFactoryCalls(SOURCE));
                assertEquals(state.expectedKind.name(), spotOutcome);
                assertMissingInStore(hosts, ZLinkAuthorityKeyCodec.spot(spotId));
                assertNoRejectedTerminalStored(hosts);
            } finally {
                release.run();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = HostState.class,
            names = {"RELOCATING", "RELOCATED"})
    void instanceSpotRequestFromRelocatingOrRelocatedHostRunsOnServingPeer(HostState state)
            throws Exception {
        try (var hosts = new Fixture(false)) {
            int sourceInstanceBefore = instanceFactoryCalls(SOURCE);
            var release = enterState(hosts, state);
            try {
                String result =
                        await(
                                hosts.source
                                        .route()
                                        .requestToSpot("inst-from-" + state, new Touch())
                                        .instanceSpot("instance")
                                        .inMesh(MESH)
                                        .timeout(WAIT)
                                        .submit(String.class));
                assertEquals(TARGET.toString(), result);
                assertEquals(sourceInstanceBefore, instanceFactoryCalls(SOURCE));
            } finally {
                release.run();
            }
        }
    }

    @Test
    void instanceSpotRequestFromDrainingHostReportsShuttingDown() throws Exception {
        try (var hosts = new Fixture(false)) {
            var drainingRelease = enterState(hosts, HostState.DRAINING);
            try {
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        awaitFailedStage(
                                        () ->
                                                hosts.source
                                                        .route()
                                                        .requestToSpot("inst-draining", new Touch())
                                                        .instanceSpot("instance")
                                                        .inMesh(MESH)
                                                        .timeout(WAIT)
                                                        .submit(String.class))
                                .kind());
            } finally {
                drainingRelease.run();
            }
        }
    }

    /** Mesh node §5.2: a registered node that does not serve is waited for until the deadline. */
    @Test
    void instanceSpotRequestWithoutServingNodeWaitsUntilItsDeadline() throws Exception {
        try (var hosts = new Fixture(false)) {
            var relocatedRelease = enterState(hosts, HostState.RELOCATED);
            await(hosts.target.shutdown(WAIT));
            await(
                    hosts.targetStore.waitUntil(
                            () -> {
                                try {
                                    return hosts
                                            .repository
                                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                                            .toCompletableFuture()
                                            .join()
                                            .items()
                                            .stream()
                                            .noneMatch(
                                                    node ->
                                                            node.state()
                                                                    == ZLinkFrameworkRuntimeState
                                                                            .SERVING);
                                } catch (RuntimeException ignored) {
                                    return false;
                                }
                            }));
            try {
                var failure =
                        awaitFailedStage(
                                () ->
                                        hosts.source
                                                .route()
                                                .requestToSpot("inst-no-peer", new Touch())
                                                .instanceSpot("instance")
                                                .inMesh(MESH)
                                                .timeout(Duration.ofSeconds(1))
                                                .submit(String.class));
                assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failure.kind());
            } finally {
                relocatedRelease.run();
            }
        }
    }

    @Test
    void userSpotDoesNotSubmitWhenPeerAdmissionFinishesAfterTheDeadline() throws Exception {
        try (var hosts = new Fixture(true, true, true)) {
            var gate = new Gate();
            hosts.peerAdmission = gate;
            var id = "expired-admission";
            var key = ZLinkAuthorityKeyCodec.spot(id);
            var abort = hosts.sourceStore.holdFirstAbort(key);
            var call =
                    hosts.source
                            .spotManager()
                            .getOrCreate(id, "spot-wide")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            try {
                await(gate.entered);
                assertFalse(hosts.spotSubmitted.isDone());
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        awaitFailedStage(() -> call).kind());
            } finally {
                gate.release.complete(null);
            }
            await(CompletableFuture.anyOf(hosts.spotSubmitted, abort.entered));
            assertFalse(hosts.spotSubmitted.isDone());
            assertTrue(abort.entered.isDone());
        }
    }

    @Test
    void aUserSpotRefusedBeforeSubmissionReleasesItsReservation() throws Exception {
        try (var hosts = new Fixture(true, true)) {
            String id = "unsent-spot";
            var key = ZLinkAuthorityKeyCodec.spot(id);
            var abort = hosts.sourceStore.holdFirstAbort(key);
            hosts.rejectSpotSubmission = true;
            var call =
                    hosts.source.spotManager().getOrCreate(id, "spot-wide").timeout(WAIT).submit();
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, awaitFailedStage(() -> call).kind());
            assertTrue(abort.entered.isDone());
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertMissingInStore(hosts, key);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "true,true",
        "true,false",
        "false,true",
        "false,false"
    })
    void bindingRefusalReleasesTheReservation(boolean actor, boolean delayed) throws Exception {
        try (var hosts = new Fixture(true, true)) {
            String id = "unsent-object";
            var key = actor ? ZLinkAuthorityKeyCodec.actor(id) : ZLinkAuthorityKeyCodec.spot(id);
            hosts.refuseSubmission = delayed;
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    awaitFailedStage(() -> hosts.submitRemote(actor, id)).kind());
            assertMissingInStore(hosts, key);
            hosts.refuseSubmission = null;
            await(hosts.submitRemote(actor, id));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "true,true",
        "true,false",
        "false,true",
        "false,false"
    })
    void remotePlacementAfterConflictWaitsForTheOriginalRight(boolean actor, boolean discard)
            throws Exception {
        try (var hosts = new Fixture(true, true)) {
            var id = "remote-reselection";
            var store = hosts.sourceStore;
            var runtime = hosts.sourceLocationRuntime;
            var key = actor ? ZLinkAuthorityKeyCodec.actor(id) : ZLinkAuthorityKeyCodec.spot(id);
            store.conflictKey = key;
            int before = actor ? actorFactoryCalls(TARGET) : spotFactoryCalls(TARGET);
            var call = hosts.submitRemote(actor, id).toCompletableFuture();
            try {
                await(store.firstConflict.entered);
                ZLinkTimerAdmissionTestRuntime.stall(runtime, hosts.sourceClock);
                store.firstConflict.release.complete(null);
                await(
                        store.waitUntil(
                                () ->
                                        call.isDone()
                                                || store.reservationWrites.get() > 1
                                                || ZLinkLocationRuntimeTestAccess.pendingAdmissions(
                                                                runtime)
                                                        == 1));
                assertEquals(1, store.reservationWrites.get());
                assertFalse(call.isDone());
                assertMissingInStore(hosts, key);
                if (discard) {
                    ZLinkLocationRuntimeTestAccess.replaceStore(runtime);
                    assertEquals(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            awaitFailedStage(() -> call).kind());
                    assertEquals(1, store.reservationWrites.get());
                    assertMissingInStore(hosts, key);
                } else {
                    assertTrue(
                            await(
                                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(
                                            hosts.source)));
                    await(call);
                    assertEquals(2, store.reservationWrites.get());
                }
                assertEquals(
                        before + (discard ? 0 : 1),
                        actor ? actorFactoryCalls(TARGET) : spotFactoryCalls(TARGET));
                assertEquals(0, pendingRequests(hosts));
            } finally {
                store.firstConflict.release.complete(null);
            }
        }
    }

    @Test
    void remoteActorOutlivesRequesterTerm() throws Exception {
        try (var hosts = new Fixture(true, true)) {
            String id = "remote-term-actor";
            var gate = hosts.targetStore.holdReadyWrite(ZLinkAuthorityKeyCodec.actor(id));
            var call = hosts.source.actorManager().create(id, "actor").timeout(WAIT).submit();
            await(gate.entered);
            try {
                endRequesterTerm(hosts);
            } finally {
                gate.release.complete(null);
            }
            assertInstanceOf(ZLinkActorCreateResult.Created.class, await(call));
        }
    }

    @Test
    void remoteUserSpotOutlivesRequesterTerm() throws Exception {
        try (var hosts = new Fixture(true, true)) {
            String id = "remote-term-spot";
            var gate = hosts.targetStore.holdReadyWrite(ZLinkAuthorityKeyCodec.spot(id));
            var call =
                    hosts.source.spotManager().getOrCreate(id, "spot-wide").timeout(WAIT).submit();
            await(gate.entered);
            try {
                endRequesterTerm(hosts);
            } finally {
                gate.release.complete(null);
            }
            assertEquals(TARGET, await(call).spot().nodeRid());
        }
    }

    private static void endRequesterTerm(Fixture hosts) throws Exception {
        var lost =
                hosts.sourceLocationRuntime
                        .startCreation()
                        .untilLost(new CompletableFuture<Void>());
        ZLinkLocationRuntimeTestAccess.replaceStore(hosts.sourceLocationRuntime);
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, awaitFailedStage(() -> lost).kind());
    }

    @Test
    void remoteUserSpotCreationContinuesAfterRequesterDeadline() throws Exception {
        try (var hosts = new Fixture(false, true)) {
            int before = spotFactoryCalls(TARGET);
            String spotId = "remote-deadline-spot";
            var gate = hosts.targetStore.holdReadyWrite(ZLinkAuthorityKeyCodec.spot(spotId));
            var creation =
                    hosts.source
                            .spotManager()
                            .getOrCreate(spotId, "spot-wide")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            gate.entered.get(5, TimeUnit.SECONDS);
            try {
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        awaitFailedStage(() -> creation).kind());
            } finally {
                gate.release.complete(null);
            }
            var completed =
                    await(
                            hosts.source
                                    .spotManager()
                                    .getOrCreate(spotId, "spot-wide")
                                    .timeout(WAIT)
                                    .submit());
            assertEquals(spotId, completed.spot().spotId());
            assertEquals(TARGET, completed.spot().nodeRid());
            assertEquals(before + 1, spotFactoryCalls(TARGET));
        }
    }

    @Test
    void requesterRenewsAnUnsentReservationOnALiveRemoteTarget() throws Exception {
        try (var hosts = new Fixture(true, true)) {
            var id = "unsent-remote-actor";
            var key = ZLinkAuthorityKeyCodec.actor(id);
            var source = hosts.sourceStore;
            var held = source.holdReadyWrite(key);
            int before = actorFactoryCalls(TARGET);
            var call =
                    hosts.source.actorManager().create(id, "actor").submit().toCompletableFuture();
            await(held.entered);
            var abort = source.holdFirstAbort(key);
            try {
                assertTrue(call.cancel(false));
                await(source.waitUntil(() -> pendingRequests(hosts) == 0));
            } finally {
                held.release.complete(null);
            }
            await(abort.entered);
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertMissingInStore(hosts, key);
            assertEquals(before, actorFactoryCalls(TARGET));
            var created = await(hosts.source.actorManager().create(id, "actor").submit());
            assertEquals(
                    TARGET,
                    org.junit.jupiter.api.Assertions.assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class, created)
                            .actor()
                            .nodeRid());
        }
    }

    @Test
    void remoteActorCreationReleasesRequesterTracking() throws Exception {
        try (var hosts = new Fixture(false, true)) {
            var result =
                    await(hosts.source.actorManager().create("remote-tracked", "actor").submit());
            var created =
                    org.junit.jupiter.api.Assertions.assertInstanceOf(
                            ZLinkActorCreateResult.Created.class, result);
            assertEquals(TARGET, created.actor().nodeRid());
            assertEquals(0, pendingRequests(hosts));
        }
    }

    private static int pendingRequests(Fixture hosts) {
        return ZLinkLocationRuntimeTestAccess.pendingCreations(
                ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source));
    }

    @Test
    void remoteActorCreationContinuesAfterRequesterDeadline() throws Exception {
        try (var hosts = new Fixture(false, true)) {
            int targetFactoryCallsBefore = actorFactoryCalls(TARGET);
            String actorId = "remote-deadline-actor";
            var gate = hosts.targetStore.holdReadyWrite(ZLinkAuthorityKeyCodec.actor(actorId));
            var creation =
                    hosts.source
                            .actorManager()
                            .create(actorId, "actor")
                            .timeout(Duration.ofSeconds(2))
                            .submit();
            var unexpectedAbort =
                    hosts.sourceStore.holdFirstAbort(ZLinkAuthorityKeyCodec.actor(actorId));
            gate.entered.get(5, TimeUnit.SECONDS);
            try {
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        awaitFailedStage(() -> creation).kind());
            } finally {
                gate.release.complete(null);
            }

            var completed =
                    await(
                            hosts.source
                                    .actorManager()
                                    .getOrCreate(actorId, "actor")
                                    .timeout(WAIT)
                                    .submit());
            ActorRef actor =
                    switch (completed) {
                        case ZLinkActorCreateResult.Created created -> created.actor();
                        case ZLinkActorCreateResult.Existing existing -> existing.actor();
                        default -> throw new AssertionError("the remote Actor was not created");
                    };
            assertEquals(TARGET, actor.nodeRid());
            assertEquals(targetFactoryCallsBefore + 1, actorFactoryCalls(TARGET));
            assertFalse(unexpectedAbort.entered.isDone());
        }
    }

    private static void assertRefusedBeforeStoreAndFactory(
            Fixture hosts,
            ZLinkFrameworkErrorKind expectedKind,
            ObjectKind object,
            Operation op,
            String newId)
            throws Exception {
        String id =
                switch (op) {
                    case CREATE_NEW, GET_OR_CREATE_NEW -> newId;
                    case GET_OR_CREATE_EXISTING ->
                            object == ObjectKind.ACTOR ? hosts.existingActor : hosts.existingSpot;
                };
        String authorityKey =
                object == ObjectKind.ACTOR
                        ? ZLinkAuthorityKeyCodec.actor(id)
                        : ZLinkAuthorityKeyCodec.spot(id);
        int readsBefore = hosts.sourceStore.readCount(authorityKey);
        // A created User Spot gets its ID from the Framework, so every object ID counts.
        var objectsBefore = Set.copyOf(hosts.sourceStore.objects);
        int actorFactoryBefore = actorFactoryCalls(SOURCE);
        int spotFactoryBefore = spotFactoryCalls(SOURCE);

        ZLinkFrameworkException failure =
                awaitFailedStage(
                        () ->
                                switch (object) {
                                    case ACTOR ->
                                            op == Operation.CREATE_NEW
                                                    ? hosts.source
                                                            .actorManager()
                                                            .create(id, "actor")
                                                            .submit()
                                                    : hosts.source
                                                            .actorManager()
                                                            .getOrCreate(id, "actor")
                                                            .submit();
                                    case USER_SPOT ->
                                            op == Operation.CREATE_NEW
                                                    ? hosts.source
                                                            .spotManager()
                                                            .create("spot-wide")
                                                            .submit()
                                                    : hosts.source
                                                            .spotManager()
                                                            .getOrCreate(id, "spot-wide")
                                                            .submit();
                                });
        assertEquals(
                expectedKind,
                failure.kind(),
                () -> object + " / " + op + ": " + failure.getMessage());
        assertEquals(readsBefore, hosts.sourceStore.readCount(authorityKey), "must not read Store");
        assertEquals(objectsBefore, hosts.sourceStore.objects, "must not touch another object");
        assertEquals(actorFactoryBefore, actorFactoryCalls(SOURCE), "actor factory must not run");
        assertEquals(spotFactoryBefore, spotFactoryCalls(SOURCE), "spot factory must not run");
        if (op != Operation.GET_OR_CREATE_EXISTING) {
            assertMissingInStore(hosts, authorityKey);
        }
    }

    /** Requires an asynchronously failed {@link CompletionStage}; synchronous throws fail. */
    private static ZLinkFrameworkException awaitFailedStage(Supplier<CompletionStage<?>> call)
            throws Exception {
        CompletionStage<?> stage = call.get();
        try {
            await(stage);
            return fail("expected failed CompletionStage");
        } catch (ExecutionException async) {
            return assertInstanceOf(ZLinkFrameworkException.class, async.getCause());
        }
    }

    private static Runnable enterState(Fixture hosts, HostState state) throws Exception {
        return switch (state) {
            case RELOCATING -> {
                var relocatingPublish = hosts.holdRelocatingPublish();
                var relocation = hosts.relocate(WAIT);
                await(relocatingPublish.entered);
                assertEquals(ZLinkFrameworkRuntimeState.RELOCATING, hosts.source.status().state());
                yield () -> {
                    relocatingPublish.release.complete(null);
                    try {
                        var result = await(relocation);
                        assertEquals(
                                ZLinkFrameworkRelocationOutcome.RELOCATED,
                                result.outcome(),
                                result::toString);
                    } catch (Exception failure) {
                        fail("relocation cleanup failed", failure);
                    }
                };
            }
            case RELOCATED -> {
                var result = await(hosts.relocate(WAIT));
                assertEquals(
                        ZLinkFrameworkRelocationOutcome.RELOCATED,
                        result.outcome(),
                        result::toString);
                assertEquals(ZLinkFrameworkRuntimeState.RELOCATED, hosts.source.status().state());
                yield () -> {};
            }
            case DRAINING -> {
                var closingGate = gate("closing:" + ANCHOR);
                var shutdown = hosts.source.shutdown(WAIT);
                await(closingGate.entered);
                assertEquals(ZLinkFrameworkRuntimeState.DRAINING, hosts.source.status().state());
                yield () -> {
                    closingGate.release.complete(null);
                    try {
                        await(shutdown);
                    } catch (Exception failure) {
                        fail("shutdown cleanup failed", failure);
                    }
                };
            }
        };
    }

    private static void assertMissingInStore(Fixture hosts, String authorityKey) throws Exception {
        var read =
                await(
                        hosts.locations.read(
                                ZLinkAuthorityKeyCodec.storeKey(authorityKey), () -> false));
        assertInstanceOf(ZLinkStoreReadMissing.class, read);
    }

    private static void assertNoRejectedTerminalStored(Fixture hosts) throws Exception {
        var scan =
                await(
                        hosts.locations.scan(
                                new ZLinkStoreScanRequest("creation-terminal", null, 100),
                                () -> false));
        if (scan
                instanceof systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult page) {
            assertTrue(page.value().items().isEmpty(), "expected no creation-terminal records");
        }
    }

    private static byte[] encodeRequest(String name) {
        return new ZLinkServiceM6AWireCodec()
                .encodeApplicationPayload(
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                name, "application/json", "{}".getBytes(StandardCharsets.UTF_8)));
    }

    private static int actorFactoryCalls(RoutingId rid) {
        return ACTOR_FACTORY_CALLS.getOrDefault(rid, new AtomicInteger()).get();
    }

    private static int spotFactoryCalls(RoutingId rid) {
        return SPOT_FACTORY_CALLS.getOrDefault(rid, new AtomicInteger()).get();
    }

    private static int instanceFactoryCalls(RoutingId rid) {
        return INSTANCE_FACTORY_CALLS.getOrDefault(rid, new AtomicInteger()).get();
    }

    private static Gate gate(String key) {
        return GATES.computeIfAbsent(key, ignored -> new Gate());
    }

    private static CompletionStage<Void> pass(String key) {
        var gate = GATES.get(key);
        if (gate == null) return CompletableFuture.completedFuture(null);
        gate.entered.complete(null);
        return gate.release;
    }

    private static final class Gate {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
    }

    private static final class CountingStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationStore delegate;
        final ConcurrentHashMap<String, AtomicInteger> reads = new ConcurrentHashMap<>();
        final Set<String> objects = ConcurrentHashMap.newKeySet();
        final AtomicInteger reservationWrites = new AtomicInteger();
        final Gate firstConflict = new Gate();
        volatile String conflictKey;
        final ConcurrentHashMap<String, Gate> heldReadyWrites = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, Gate> rejectedAborts = new ConcurrentHashMap<>();

        ZLinkLocationRepository withReservationConflict() {
            var delegate = new ZLinkProviderLocationRepository(this);
            var api = ZLinkLocationRepository.class;
            return api.cast(
                    java.lang.reflect.Proxy.newProxyInstance(
                            api.getClassLoader(),
                            new Class<?>[] {api},
                            (proxy, method, args) -> {
                                if (method.getName().equals("reserve")
                                        && args[0] instanceof ZLinkObjectReservationRequest held
                                        && held.authorityKey().equals(conflictKey)
                                        && reservationWrites.incrementAndGet() == 1) {
                                    // The winner leaves before the requester reads the authority
                                    // again.
                                    return delegate.reserve(held, () -> false)
                                            .thenCompose(
                                                    won -> {
                                                        var row =
                                                                assertInstanceOf(
                                                                                ZLinkObjectReserved
                                                                                        .class,
                                                                                won)
                                                                        .reservation();
                                                        return delegate.read(
                                                                        held.authorityKey(),
                                                                        () -> false)
                                                                .thenCompose(
                                                                        current ->
                                                                                delegate.abort(
                                                                                                row,
                                                                                                () ->
                                                                                                        false)
                                                                                        .thenCompose(
                                                                                                ignored -> {
                                                                                                    firstConflict
                                                                                                            .entered
                                                                                                            .complete(
                                                                                                                    null);
                                                                                                    return firstConflict
                                                                                                            .release
                                                                                                            .thenApply(
                                                                                                                    released ->
                                                                                                                            new ZLinkObjectConflict(
                                                                                                                                    current));
                                                                                                }));
                                                    });
                                }
                                try {
                                    return method.invoke(delegate, args);
                                } catch (java.lang.reflect.InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            }));
        }

        Gate holdFirstAbort(String key) {
            var gate = new Gate();
            rejectedAborts.put(ZLinkAuthorityKeyCodec.storeKey(key).value(), gate);
            return gate;
        }

        final AtomicReference<Gate> heldRelocatingPublish = new AtomicReference<>();
        private volatile Gate takenRelocatingPublish;

        CountingStore(ZLinkInMemoryLocationStore delegate) {
            this.delegate = delegate;
        }

        int readCount(String authorityKey) {
            return reads.getOrDefault(
                            ZLinkAuthorityKeyCodec.storeKey(authorityKey).value(),
                            new AtomicInteger())
                    .get();
        }

        Gate holdReadyWrite(String authorityKey) {
            var gate = new Gate();
            String key = ZLinkAuthorityKeyCodec.storeKey(authorityKey).value();
            if (heldReadyWrites.putIfAbsent(key, gate) != null)
                throw new IllegalStateException("a Ready write is already held");
            return gate;
        }

        private void recordObject(ZLinkStoreKey key) {
            if (key.value().startsWith("authority\0")) objects.add(key.value());
        }

        void releaseHeld() {
            for (var gate : new Gate[] {heldRelocatingPublish.get(), takenRelocatingPublish}) {
                if (gate != null) gate.release.complete(null);
            }
        }

        CompletableFuture<Void> waitUntil(Supplier<Boolean> condition) {
            var future = new CompletableFuture<Void>();
            CompletableFuture.runAsync(
                    () -> {
                        long deadline = System.nanoTime() + WAIT.toNanos();
                        while (System.nanoTime() < deadline) {
                            if (condition.get()) {
                                future.complete(null);
                                return;
                            }
                            try {
                                Thread.sleep(10);
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                future.completeExceptionally(interrupted);
                                return;
                            }
                        }
                        future.completeExceptionally(new AssertionError("condition timed out"));
                    });
            return future;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            reads.computeIfAbsent(key.value(), ignored -> new AtomicInteger()).incrementAndGet();
            recordObject(key);
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            for (var mutation : request.mutations()) {
                if (mutation
                        instanceof
                        systems.zlink.framework.locationprovider.ZLinkStoreDelete delete) {
                    var rejected = rejectedAborts.remove(delete.key().value());
                    if (rejected != null) {
                        rejected.entered.complete(null);
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("Abort had no reply"));
                    }
                }
                if (mutation instanceof ZLinkStorePut put) recordObject(put.key());
            }
            CompletionStage<Void> start = CompletableFuture.completedFuture(null);
            var relocatingGate = heldRelocatingPublish.get();
            if (relocatingGate != null
                    && isSourceRelocatingDescriptorWrite(request)
                    && heldRelocatingPublish.compareAndSet(relocatingGate, null)) {
                takenRelocatingPublish = relocatingGate;
                relocatingGate.entered.complete(null);
                start = relocatingGate.release;
            }
            for (var mutation : request.mutations()) {
                if (!(mutation instanceof ZLinkStorePut put)) continue;
                var readyGate = heldReadyWrites.remove(put.key().value());
                if (readyGate == null) continue;
                readyGate.entered.complete(null);
                start = start.thenCompose(ignored -> readyGate.release);
                break;
            }
            return start.thenCompose(ignored -> delegate.write(request, cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        private static boolean isSourceRelocatingDescriptorWrite(ZLinkStoreWriteRequest request) {
            var sourceKey = ZLinkProviderDescriptorRepository.meshKey(MESH, SOURCE);
            for (var mutation : request.mutations()) {
                if (!(mutation instanceof ZLinkStorePut put)) continue;
                if (!sourceKey.equals(put.key())) continue;
                String value = new String(put.bytes(), StandardCharsets.UTF_8);
                if (value.contains("\"relocating\"")) return true;
            }
            return false;
        }
    }

    private static final class Fixture implements AutoCloseable {
        final ZLinkInMemoryLocationStore locations = new ZLinkInMemoryLocationStore();
        final ZLinkProviderLocationRepository repository =
                new ZLinkProviderLocationRepository(locations);
        final CountingStore sourceStore = new CountingStore(locations);
        final CountingStore targetStore = new CountingStore(locations);
        volatile boolean rejectSpotSubmission;
        volatile Boolean refuseSubmission;

        CompletionStage<?> submitRemote(boolean actor, String id) {
            return actor
                    ? source.actorManager().create(id, "actor").timeout(WAIT).submit()
                    : source.spotManager().getOrCreate(id, "spot-wide").timeout(WAIT).submit();
        }

        volatile Gate peerAdmission;
        final CompletableFuture<Void> spotSubmitted = new CompletableFuture<>();

        private ZLinkInternalMeshNode wrapSource(ZLinkInternalMeshNode node) {
            var api = ZLinkInternalMeshNode.class;
            return api.cast(
                    java.lang.reflect.Proxy.newProxyInstance(
                            api.getClassLoader(),
                            new Class<?>[] {api},
                            (proxy, method, args) -> {
                                var gate = peerAdmission;
                                if (gate != null
                                        && method.getName()
                                                .equals("observePeerAdmissionExpectation")) {
                                    gate.entered.complete(null);
                                    return gate.release;
                                }
                                if (gate != null
                                        && method.getName().equals("requestAcceptedUserSpotCreate"))
                                    spotSubmitted.complete(null);
                                if (rejectSpotSubmission
                                        && method.getName()
                                                .equals("requestAcceptedUserSpotCreate")) {
                                    var request =
                                            ZLinkServiceOperationRegistry.prepareOperation(
                                                    java.util.UUID.randomUUID());
                                    request.completeExceptionally(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "no connection"));
                                    return request;
                                }
                                if (refuseSubmission != null
                                        && (method.getName().equals("requestAcceptedUserSpotCreate")
                                                || method.getName()
                                                        .equals("requestAcceptedActorCreate"))) {
                                    return systems.zlink.framework.runtime.binding
                                            .ZLinkJavaRawServicePortContractTest.refuseCreate(
                                            refuseSubmission);
                                }
                                try {
                                    return method.invoke(node, args);
                                } catch (java.lang.reflect.InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            }));
        }

        final AtomicLong sourceClock = new AtomicLong();
        final ZLinkLocationRuntime sourceLocationRuntime;
        final ZLinkFrameworkRuntime source;
        final ZLinkFrameworkRuntime target;
        String existingActor;
        String existingSpot;
        final ZLinkLocationRepository targetRepository;

        Fixture(boolean manualHeartbeatOnSource) throws Exception {
            this(manualHeartbeatOnSource, false);
        }

        Fixture(boolean manualHeartbeatOnSource, boolean remoteCreationOnly) throws Exception {
            this(manualHeartbeatOnSource, remoteCreationOnly, false);
        }

        private final AtomicReference<ZLinkLocationRepository> targetRepoRef =
                new AtomicReference<>();

        private ZLinkFrameworkRuntime startTarget(String peer) throws Exception {
            return ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                    options(TARGET, targetStore, peer),
                    new ZLinkJavaBackendAdapterFactory(),
                    ZLinkHandlerActivator.reflection(),
                    null,
                    new ZLinkFrameworkRuntimeTestAccess.Construction()
                            .spotOperationAuthorityStore(
                                    repo -> {
                                        targetRepoRef.set(repo);
                                        return repo;
                                    }));
        }

        Fixture(
                boolean manualHeartbeatOnSource,
                boolean remoteCreationOnly,
                boolean connectFromSource)
                throws Exception {
            var earlyTarget = connectFromSource ? startTarget(null) : null;
            if (connectFromSource) awaitReady(earlyTarget);
            String endpoint =
                    connectFromSource
                            ? earlyTarget
                                    .listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                    .endpoint()
                            : null;
            DefaultZLinkFrameworkOptions sourceOptions =
                    options(SOURCE, sourceStore, endpoint, !remoteCreationOnly);
            if (manualHeartbeatOnSource) {
                var locationStores =
                        ZLinkRegisteredLocationStores.fromUnified(
                                sourceStore.withReservationConflict());
                sourceLocationRuntime =
                        ZLinkTimerAdmissionTestRuntime.createWithManualHeartbeat(
                                locationStores,
                                Duration.ofSeconds(30),
                                ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                                ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                                sourceClock);
                source =
                        ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                                sourceOptions,
                                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                        new ZLinkJavaBackendAdapterFactory(), this::wrapSource),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .locationStores(locationStores)
                                        .locationRuntime(sourceLocationRuntime));
            } else {
                sourceLocationRuntime = null;
                source = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions);
            }
            awaitReady(source);
            await(
                    source.spotManager()
                            .getOrCreate(ANCHOR, remoteCreationOnly ? "anchor" : "spot-wide")
                            .submit());
            target =
                    connectFromSource
                            ? earlyTarget
                            : startTarget(
                                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                            .endpoint());
            targetRepository = targetRepoRef.get();
            awaitReady(target);
            for (var host : List.of(source, target)) {
                try (var ready =
                        ZLinkRelocationObservationPublicTest.observe(
                                host.routeMeshRuntime().observe(MESH, 8),
                                status -> status.isReady() && status.readyPeerCount() > 0)) {
                    await(ready.result);
                }
            }
        }

        /** Creates objects until this host owns one of each kind. */
        void seedExistingOnSource() throws Exception {
            for (int i = 0; existingActor == null; i++) {
                var created =
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                await(
                                        source.actorManager()
                                                .create(EXISTING_ACTOR + "-" + i, "actor")
                                                .submit()));
                if (SOURCE.equals(created.actor().nodeRid())) {
                    existingActor = created.actor().actorId();
                }
            }
            for (int i = 0; existingSpot == null; i++) {
                var created =
                        await(
                                source.spotManager()
                                        .getOrCreate(EXISTING_SPOT + "-" + i, "spot-wide")
                                        .submit());
                if (SOURCE.equals(created.spot().nodeRid())) {
                    existingSpot = created.spot().spotId();
                }
            }
        }

        Gate holdRelocatingPublish() {
            var gate = new Gate();
            sourceStore.heldRelocatingPublish.set(gate);
            return gate;
        }

        CompletionStage<ZLinkFrameworkRelocationResult> relocate(Duration deadline) {
            return source.relocate(
                    new ZLinkFrameworkRelocationOptions(
                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE, null, deadline));
        }

        systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor
                sourceDescriptor() throws Exception {
            return await(repository.listMeshNodes(MESH, ZLinkPageRequest.firstPage()))
                    .items()
                    .stream()
                    .filter(node -> SOURCE.equals(node.rid()))
                    .findFirst()
                    .orElseThrow();
        }

        @Override
        public void close() {
            GATES.values().forEach(gate -> gate.release.complete(null));
            sourceStore.releaseHeld();
            targetStore.releaseHeld();
            try {
                target.close();
            } finally {
                source.close();
            }
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, ZLinkLocationStore locations, String peer) {
        return options(rid, locations, peer, true);
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid,
            ZLinkLocationStore locations,
            String peer,
            boolean creationPlacementEnabled) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (peer != null) node.peerConnections().connect(peer);
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        if (creationPlacementEnabled)
            objects.addActorFactory(
                    "actor", Player.class, PlayerFactory.class, f -> f.recreateOnRelocation());
        objects.addSpotFactory(
                creationPlacementEnabled ? "spot-wide" : "anchor",
                WideRoom.class,
                f -> f.recreateOnRelocation());
        objects.addInstanceSpotFactory(
                "instance", LiveInstance.class, f -> f.recreateOnRelocation());
        return options;
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    public record Touch() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage request) {
            ACTOR_FACTORY_CALLS
                    .computeIfAbsent(context.nodeRid(), ignored -> new AtomicInteger())
                    .incrementAndGet();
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

        @Override
        public void configure() {}
    }

    public record WideRoom(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<Void> onInitialize() {
            SPOT_FACTORY_CALLS
                    .computeIfAbsent(context.nodeRid(), ignored -> new AtomicInteger())
                    .incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing() {
            return pass("closing:" + context.spotId());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public void configure() {}
    }

    public record LiveInstance(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public CompletionStage<Void> onInitialize() {
            INSTANCE_FACTORY_CALLS
                    .computeIfAbsent(context.nodeRid(), ignored -> new AtomicInteger())
                    .incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addPacket(TouchHandler.class);
        }
    }

    public static final class TouchHandler
            implements ZLinkSpotRequestHandler<LiveInstance, Touch, String> {
        @Override
        public CompletionStage<String> handle(LiveInstance spot, Touch request) {
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }
}
