package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkActorJoinStoreAdmissionTest {
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(1);
    private static final String ACTOR_ID = "actor-a";
    private static final RoutingId NODE = RoutingId.from("node-a");

    @Test
    void localJoinAcceptedOnSpotLifecycleLaneCompletesAfterHostBeginsDraining() throws Exception {
        var options =
                new systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions();
        options.addLocationStore(
                new systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore());
        var node = options.addRouteMesh("drain-join");
        node.listen("inproc://join-drain-" + System.nanoTime()).setRoutingId(NODE);
        node.objects()
                .server()
                .addSpotFactory(
                        "drain-room", DrainRoom.class, factory -> factory.disableRelocation());
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        AtomicInteger callbacks = new AtomicInteger();
        try (var framework =
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.start(
                        options,
                        new systems.zlink.framework.runtime.binding
                                .ZLinkJavaBackendAdapterFactory())) {
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.startupCompletion(
                            framework)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
                            .renewOwnerLeaseOnce(framework)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            framework
                    .spotManager()
                    .getOrCreate("drain-room-a", "drain-room")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ZLinkSpotRuntime host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            framework);
            SpotActivation activation = host.spotLifecycle().spotActivationFor("drain-room-a");
            var jobs = options.registration().applicationJobQueue();
            var held =
                    jobs.acquire(
                                    systems.zlink.framework.runtime.internal.dispatch
                                            .ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            try {
                // Only job memory holds back a local join: one queued job reaches its limit.
                held.setPayloadBytes(jobs.jobMemoryLimitBytes());
                held.queued();
                var cancelled =
                        activation
                                .admitActorJoin(
                                        () -> {
                                            callbacks.incrementAndGet();
                                            return CompletableFuture.completedFuture(
                                                    ZLinkSpotActorJoinResult.accept());
                                        })
                                .toCompletableFuture();
                assertEquals(1, jobs.snapshot().capacityWaiters());
                assertTrue(cancelled.cancel(false));
                var cancellation = assertThrows(CompletionException.class, cancelled::join);
                org.junit.jupiter.api.Assertions.assertInstanceOf(
                        java.util.concurrent.CancellationException.class, cancellation.getCause());
                assertEquals(0, jobs.snapshot().capacityWaiters());
                assertEquals(0, callbacks.get());
            } finally {
                held.close();
            }
            assertEquals(0, jobs.snapshot().permitsInUse());
            try {
                activation.context.enqueueJoinLifecycle(
                        () -> {
                            entered.complete(null);
                            return release;
                        });
                entered.get(5, TimeUnit.SECONDS);
                var accepted =
                        activation.admitActorJoin(
                                () -> {
                                    callbacks.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            ZLinkSpotActorJoinResult.accept());
                                });
                activation
                        .context
                        .enqueueInfrastructureDispatch(
                                () -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                host.beginDrain().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(0, callbacks.get());
                org.junit.jupiter.api.Assertions.assertFalse(
                        accepted.toCompletableFuture().isDone());
                release.complete(null);
                assertTrue(accepted.toCompletableFuture().get(5, TimeUnit.SECONDS).accepted());
                assertEquals(1, callbacks.get());
                var rejected =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        activation
                                                .admitActorJoin(
                                                        () -> {
                                                            callbacks.incrementAndGet();
                                                            return CompletableFuture
                                                                    .completedFuture(
                                                                            ZLinkSpotActorJoinResult
                                                                                    .accept());
                                                        })
                                                .toCompletableFuture()
                                                .join());
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        ((ZLinkFrameworkException) rejected.getCause()).kind());
                assertEquals(1, callbacks.get());
            } finally {
                release.complete(null);
            }
        }
    }

    public static final class DrainRoom
            implements systems.zlink.framework.spots.ZLinkSpot<ZLinkActor> {
        private final systems.zlink.framework.spots.ZLinkSpotContext context;

        public DrainRoom(systems.zlink.framework.spots.ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public systems.zlink.framework.spots.ZLinkSpotContext context() {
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
    }

    @Test
    void canonicalCommand28IngressUsesStoreResolvedTypeForCanonicalAdmission() throws Exception {
        var actor = actorFence(ACTOR_ID, 7L, NODE, -9L, 2L, 3L);
        var target = spotFence("spot", 11L, NODE, -9L, 2L, 3L);
        byte[] expectedPayload = "payload".getBytes(StandardCharsets.UTF_8);
        var withPayload =
                canonicalJoin(41L, actor, false, target).toBuilder()
                        .setPayloadDescriptor(
                                ServiceWireV1.PayloadDescriptor.newBuilder()
                                        .setPacketName("JoinRequest")
                                        .setContentType("application/json"))
                        .build();
        var withoutPayload = canonicalJoin(42L, actor, true, target);
        for (var input : List.of(withPayload, withoutPayload)) {
            byte[] payload = input.hasPayloadDescriptor() ? expectedPayload : new byte[0];
            var record = ServiceWireV1.ServiceRecord.newBuilder().setActorJoin(input).build();
            var parsed =
                    ZLinkServiceM6AWireCodec.decodeRecord(
                            java.nio.ByteBuffer.wrap(
                                    ZLinkServiceM6AWireCodec.encodeRecord(
                                            record, java.nio.ByteBuffer.wrap(payload))));
            var decoded = parsed.getActorJoin();
            assertEquals(input.hasPayloadDescriptor(), decoded.hasPayloadDescriptor());
            if (decoded.hasPayloadDescriptor()) {
                assertEquals("JoinRequest", decoded.getPayloadDescriptor().getPacketName());
                assertEquals("application/json", decoded.getPayloadDescriptor().getContentType());
            }
            AtomicInteger callbacks = new AtomicInteger();
            AtomicReference<ZLinkActorJoinRelocationPort.CanonicalAdmission> admitted =
                    new AtomicReference<>();
            var acceptedAt = Instant.EPOCH.plusSeconds(5);
            var targetClock = new AtomicReference<>(Instant.EPOCH);
            var permit =
                    new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1)
                            .acquire("test");
            var result =
                    admission(Map.of("canonical-type", Factory.class), admitted::set)
                            .prepareCanonicalRoutedActor(
                                    ZLinkSpotRuntime.canonicalActorJoinRequest(
                                            decoded, NODE, REQUEST_TIMEOUT),
                                    "spot",
                                    new Object(),
                                    decoded,
                                    payload,
                                    targetClock::get,
                                    ignored -> CompletableFuture.completedFuture(null),
                                    ignored -> {
                                        targetClock.set(acceptedAt);
                                        callbacks.incrementAndGet();
                                        return CompletableFuture.completedFuture(
                                                ZLinkSpotActorJoinResult.accept());
                                    },
                                    permit)
                            .whenComplete((ignored, failure) -> permit.closeIfUntransferred())
                            .toCompletableFuture()
                            .join();
            assertEquals(true, result.accepted());
            assertEquals(1, callbacks.get());
            assertArrayEquals(payload, admitted.get().rawRequest());
            assertEquals(
                    decoded.hasPayloadDescriptor()
                            ? "application/json"
                            : "application/octet-stream",
                    admitted.get().requestContentType());
            assertEquals(acceptedAt.plus(REQUEST_TIMEOUT), admitted.get().preparationDeadline());
            assertEquals(
                    "canonical-type",
                    admitted.get().actorType(),
                    "command-28 omits actorType; canonical admission must use the Store row");
        }
    }

    @Test
    void malformedCanonicalBodyIsRejectedAndCanonicalFenceFailureStaysTyped() {
        byte[] legacy = {0x5a, 0x4d, 1, 28, 0};
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(legacy)));
        var malformed =
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setActorJoin(ServiceWireV1.ActorJoin.getDefaultInstance())
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                malformed, 0, ServiceWireValidator.NO_CONTEXT));

        var forgedActor = actorFence(ACTOR_ID, 7L, NODE, -9L, 2L, 4L);
        var target = spotFence("spot", 11L, NODE, -9L, 2L, 3L);
        var forged = canonicalJoin(43L, forgedActor, false, target);
        var permit =
                new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1)
                        .acquire("test");
        CompletionException error =
                assertThrows(
                        CompletionException.class,
                        () ->
                                admission(Map.of("canonical-type", Factory.class))
                                        .prepareCanonicalRoutedActor(
                                                ZLinkSpotRuntime.canonicalActorJoinRequest(
                                                        forged, NODE, REQUEST_TIMEOUT),
                                                "spot",
                                                new Object(),
                                                forged,
                                                new byte[0],
                                                () -> Instant.EPOCH,
                                                ignored -> CompletableFuture.completedFuture(null),
                                                ignored ->
                                                        CompletableFuture.completedFuture(
                                                                ZLinkSpotActorJoinResult.accept()),
                                                permit)
                                        .whenComplete(
                                                (ignored, failure) -> permit.closeIfUntransferred())
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                ((ZLinkFrameworkException) error.getCause()).kind());
    }

    static ServiceWireV1.ActorRouteFence actorFence(
            String id,
            long generation,
            RoutingId node,
            long lifecycle,
            long authority,
            long lease) {
        return ServiceWireV1.ActorRouteFence.newBuilder()
                .setActorId(id)
                .setActorObjectGeneration(generation)
                .setTargetNodeRid(ByteString.copyFrom(node.toBytes()))
                .setTargetNodeGeneration(lifecycle)
                .setExpectedAuthorityOwnerGeneration(authority)
                .setExpectedOwnerLeaseGeneration(lease)
                .build();
    }

    static ServiceWireV1.SpotRouteFence spotFence(
            String id,
            long generation,
            RoutingId node,
            long lifecycle,
            long authority,
            long lease) {
        return ServiceWireV1.SpotRouteFence.newBuilder()
                .setSpotId(id)
                .setSpotObjectGeneration(generation)
                .setTargetNodeRid(ByteString.copyFrom(node.toBytes()))
                .setTargetNodeGeneration(lifecycle)
                .setExpectedAuthorityOwnerGeneration(authority)
                .setExpectedOwnerLeaseGeneration(lease)
                .build();
    }

    static ServiceWireV1.ActorJoin canonicalJoin(
            long correlation,
            ServiceWireV1.ActorRouteFence actor,
            boolean entry,
            ServiceWireV1.SpotRouteFence target) {
        return ServiceWireV1.ActorJoin.newBuilder()
                .setCorrelation(correlation)
                .setActor(actor)
                .setEntry(entry)
                .setTargetSpot(target)
                .build();
    }

    private static ZLinkActorSpotAdmission admission(
            Map<String, Class<? extends ZLinkActorFactory>> factories) {
        return admission(factories, ignored -> {});
    }

    private static ZLinkActorSpotAdmission admission(
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            java.util.function.Consumer<ZLinkActorJoinRelocationPort.CanonicalAdmission>
                    canonicalAdmission) {
        ZLinkInternalSpotNode node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) ->
                                        "routingId".equals(method.getName()) ? NODE : null);
        ZLinkActorRuntime runtime =
                new ZLinkActorRuntime(
                        node, factories, REQUEST_TIMEOUT, new ZLinkJsonMessageSerializer());
        runtime.setActorJoinAuthorityStore(store());
        runtime.setActorJoinRelocationPort(
                new ZLinkActorJoinRelocationPort() {
                    @Override
                    public CompletionStage<Void> discardTargetJoins(Object targetSpot) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Submission> relocate(Goal goal, Duration timeout) {
                        return CompletableFuture.failedFuture(
                                new AssertionError("relocation is outside admission coverage"));
                    }

                    @Override
                    public void admit(Admission admission) {
                        throw new AssertionError("legacy admission is outside canonical coverage");
                    }

                    @Override
                    public void admitCanonical(
                            CanonicalAdmission admission,
                            systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission.Permit
                                    admissionPermit) {
                        canonicalAdmission.accept(admission);
                        admissionPermit.close();
                    }
                });
        ZLinkActorSpotAdmission admission = new ZLinkActorSpotAdmission();
        admission.attach(runtime, () -> false, null);
        return admission;
    }

    private static ZLinkLocationRepository store() {
        ZLinkAuthoritySnapshot row =
                authoritySnapshot(
                        "v1",
                        new byte[0],
                        7L,
                        2L,
                        "owner",
                        3L,
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                ZLinkPlacementObjectKind.ACTOR,
                                "canonical-type",
                                new ZLinkMeshNodeDescriptorKey("mesh", NODE),
                                -9L,
                                ZLinkPlacementCapacityBundle.actor(1)),
                        Instant.now());
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) ->
                                "read".equals(method.getName())
                                        ? CompletableFuture.completedFuture(row)
                                        : null);
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public java.util.concurrent.CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.failedFuture(new AssertionError("not instantiated"));
        }
    }
}
