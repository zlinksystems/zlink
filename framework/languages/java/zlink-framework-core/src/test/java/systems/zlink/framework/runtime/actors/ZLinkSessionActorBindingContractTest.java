package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorBindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorUnbindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.streams.ZLinkStreamBindingIndex;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkSessionActor;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

final class ZLinkSessionActorBindingContractTest {
    private static final int MIXED_RELAY_ATTEMPTS = 1000;
    private static final int MIXED_PARALLEL_RELAYS = 64;

    @ParameterizedTest
    @ValueSource(ints = {10, 17})
    void bindUsesOnlyEntryBudgetAfterAuthorityLookup(int lookupSeconds) {
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var lookup = new CompletableFuture<ZLinkAuthorityReadResult>();
        var codec = new ZLinkActorAuthorityPayloadCodec();
        var snapshot =
                authoritySnapshot(
                        "v1",
                        codec.encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "test",
                                "actor-1",
                                "entry-spot",
                                1,
                                1,
                                "owner",
                                1,
                                MESH,
                                NODE_A,
                                3),
                        7,
                        5,
                        "owner",
                        1,
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                ZLinkPlacementObjectKind.ACTOR,
                                "test",
                                new ZLinkMeshNodeDescriptorKey(MESH, NODE_A),
                                3,
                                ZLinkPlacementCapacityBundle.actor(1)),
                        java.time.Instant.now());
        var store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                reads.incrementAndGet();
                                                yield lookup;
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    new ZLinkLocationOwnerToken(
                                                                            "owner", 1),
                                                                    java.time.Instant.now()
                                                                            .plusSeconds(60),
                                                                    java.time.Instant.now()));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var node = authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 5, 1)));
        var actors =
                new ZLinkActorRuntime(node, Map.of(), Duration.ofSeconds(30), new RawSerializer());
        var locations =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions());
        actors.setStoreLocationResolvers(locations);
        var stream = new FakeStream();
        var acknowledgement = new CompletableFuture<Void>();
        var rejection = new IllegalStateException("bind rejected after budget capture");
        stream.bindingAcknowledgement = acknowledgement;
        var runtime =
                new ZLinkSessionActorsRuntime(
                                node,
                                stream,
                                SESSION,
                                actors,
                                new RawSerializer(),
                                null,
                                true,
                                ZLinkStreamCodec.RAW,
                                null,
                                Duration.ofSeconds(30),
                                new java.util.concurrent.atomic.AtomicLong()::incrementAndGet,
                                clock::get,
                                Map.of(MESH, node),
                                ignored -> {})
                        .bindingTimeout(Duration.ofSeconds(17));
        stream.runtime = runtime;
        try {
            var binding =
                    runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture();
            assertEquals(1, reads.get());
            assertTrue(stream.binds.isEmpty());
            clock.set(Duration.ofSeconds(lookupSeconds).toNanos());
            lookup.complete(snapshot);
            if (lookupSeconds == 17) {
                acknowledgement.completeExceptionally(rejection);
                var failure = assertThrows(CompletionException.class, binding::join);
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                assertTrue(stream.binds.isEmpty());
                assertTrue(runtime.bound().isEmpty());
            } else {
                Duration submittedTimeout = stream.bindSubmitted.join();
                acknowledgement.completeExceptionally(rejection);
                var failure = assertThrows(CompletionException.class, binding::join);
                assertSame(rejection, failure.getCause());
                assertEquals(List.of("actor-1"), stream.binds);
                assertEquals(Duration.ofSeconds(7), submittedTimeout);
                assertTrue(runtime.bound().isEmpty());
            }
        } finally {
            acknowledgement.completeExceptionally(rejection);
            locations.close();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "different-generation, INVALID_OPERATION",
        "stale-location, UNAVAILABLE",
        "missing-authority, NOT_FOUND"
    })
    void bindClassifiesAuthorityAndRouteFailures(
            String scenario, ZLinkFrameworkErrorKind expected) {
        var codec = new ZLinkActorAuthorityPayloadCodec();
        var snapshot =
                authoritySnapshot(
                        "v1",
                        codec.encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "test",
                                "actor-1",
                                "entry-spot",
                                1,
                                1,
                                "owner",
                                1,
                                MESH,
                                NODE_A,
                                3),
                        7,
                        5,
                        "owner",
                        1,
                        new ZLinkPlacementAllocation(
                                ZLinkPlacementAllocationState.ACTIVE,
                                ZLinkPlacementObjectKind.ACTOR,
                                "test",
                                new ZLinkMeshNodeDescriptorKey(MESH, NODE_A),
                                3,
                                ZLinkPlacementCapacityBundle.actor(1)),
                        java.time.Instant.now());
        var store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "read" ->
                                                    CompletableFuture.completedFuture(
                                                            scenario.equals("missing-authority")
                                                                    ? new ZLinkAuthorityMissing(
                                                                            java.time.Instant.now())
                                                                    : snapshot);
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    new ZLinkLocationOwnerToken(
                                                                            "owner", 1),
                                                                    java.time.Instant.now()
                                                                            .plusSeconds(60),
                                                                    java.time.Instant.now()));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var node = authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 5, 1)));
        var actors =
                new ZLinkActorRuntime(node, Map.of(), Duration.ofSeconds(30), new RawSerializer());
        var locations =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        new ZLinkLocationOptions());
        actors.setStoreLocationResolvers(locations);
        var stream = new FakeStream();
        var runtime =
                new ZLinkSessionActorsRuntime(
                        node,
                        stream,
                        SESSION,
                        actors,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofSeconds(30),
                        new java.util.concurrent.atomic.AtomicLong()::incrementAndGet,
                        System::nanoTime,
                        Map.of(MESH, node),
                        ignored -> {});
        stream.runtime = runtime;
        try {
            var submitted =
                    switch (scenario) {
                        case "different-generation" -> new ActorRef("actor-1", 8, MESH, NODE_A);
                        case "stale-location" -> new ActorRef("actor-1", 7, MESH, NODE_B);
                        default -> new ActorRef("actor-1", 7, MESH, NODE_A);
                    };

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> runtime.bind(submitted).toCompletableFuture().join());

            assertEquals(
                    expected,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertTrue(stream.binds.isEmpty());
            assertTrue(runtime.bound().isEmpty());
        } finally {
            locations.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(100)
    void confirmedActorLeaseUpdatesBothCopiesOnlyInTheCurrentSessionGate() {
        var stream = new FakeStream();
        var runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        long generation = runtime.boundBindingGeneration("actor-1").orElseThrow();
        var actor = new ZLinkBackendActorRef(NODE_A, "actor-1", 7);
        var publications = new java.util.concurrent.atomic.AtomicInteger();
        java.util.function.BooleanSupplier publish =
                () -> {
                    publications.incrementAndGet();
                    return true;
                };
        runtime.refreshActorLease(actor, generation + 1, 6, publish).toCompletableFuture().join();
        runtime.refreshActorLease(
                        new ZLinkBackendActorRef(NODE_A, "actor-1", 8), generation, 6, publish)
                .toCompletableFuture()
                .join();
        runtime.refreshActorLease(
                        new ZLinkBackendActorRef(NODE_B, "actor-1", 7), generation, 6, publish)
                .toCompletableFuture()
                .join();
        assertEquals(0, publications.get());
        runtime.refreshActorLease(actor, generation, 6, () -> false).toCompletableFuture().join();
        runtime.refreshActorLease(actor, generation, 6, publish).toCompletableFuture().join();
        assertEquals(1, publications.get());
        var old = seal(relocation(), NODE_A, 9, 5, generation);
        assertThrows(
                CompletionException.class,
                () -> runtime.applyRelocationSealCommand(old).toCompletableFuture().join());
        assertTrue(
                runtime.applyRelocationSealCommand(seal(relocation(), NODE_A, 9, 6, generation))
                        .toCompletableFuture()
                        .join()
                        .sealed());
        assertEquals(generation, runtime.boundBindingGeneration("actor-1").orElseThrow());
        runtime.notifyDisconnectedAll().toCompletableFuture().join();
    }

    @Test
    void destroyUnbindsOnlyTheMatchingGenerationBeforeRebindingTheActorId() {
        var stream = new FakeStream();
        var runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        long oldBindingGeneration = runtime.boundBindingGeneration("actor-1").orElseThrow();
        var unbound =
                new ZLinkServiceM6BWireCodec.BoundSessionUnbound(
                        "actor-1",
                        7,
                        new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                RoutingId.from("session-owner"),
                                3,
                                "session-owner",
                                3,
                                SESSION,
                                oldBindingGeneration));

        runtime.unbindCurrentBinding(unbound, () -> true).toCompletableFuture().join();

        assertTrue(runtime.find("actor-1").isEmpty());
        assertEquals(
                List.of("$zlink.actor.bound", "$zlink.actor.generation", "$zlink.actor.unbound"),
                stream.controlNames());

        runtime.bind(new ActorRef("actor-1", 8, MESH, NODE_A)).toCompletableFuture().join();

        assertEquals(
                List.of(
                        "$zlink.actor.bound",
                        "$zlink.actor.generation",
                        "$zlink.actor.unbound",
                        "$zlink.actor.bound",
                        "$zlink.actor.generation"),
                stream.controlNames());
        assertEquals(stream.controlSlot(0), stream.controlSlot(2));
        assertNotEquals(stream.controlSlot(0), stream.controlSlot(3));
        assertEquals(8, runtime.find("actor-1").orElseThrow().ref().objectGeneration());
        runtime.unbindCurrentBinding(unbound, () -> true).toCompletableFuture().join();
        assertEquals(8, runtime.find("actor-1").orElseThrow().ref().objectGeneration());
        assertEquals(5, stream.controlNames().size());
        runtime.notifyDisconnectedAll().toCompletableFuture().join();
    }

    @Test
    void destroyDoesNotWaitForUnboundControlDelivery() throws Exception {
        var stream = new FakeStream();
        var runtime = runtime(stream);
        var actor = new ActorRef("actor-1", 7, MESH, NODE_A);
        runtime.bind(actor).toCompletableFuture().join();
        long bindingGeneration = runtime.boundBindingGeneration(actor.actorId()).orElseThrow();
        stream.holdUnboundControl = true;
        var unbound =
                new ZLinkServiceM6BWireCodec.BoundSessionUnbound(
                        actor.actorId(),
                        7,
                        new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                RoutingId.from("session-owner"),
                                3,
                                "session-owner",
                                3,
                                SESSION,
                                bindingGeneration));

        var destroy = runtime.unbindCurrentBinding(unbound, () -> true).toCompletableFuture();
        try {
            stream.unboundControlSubmitted.get(5, TimeUnit.SECONDS);
            destroy.get(5, TimeUnit.SECONDS);
            assertTrue(runtime.find(actor.actorId()).isEmpty());
            assertEquals(
                    1,
                    stream.controlNames().stream().filter("$zlink.actor.unbound"::equals).count());
        } finally {
            stream.unboundControlDelivery.complete(null);
        }
        assertEquals(
                1, stream.controlNames().stream().filter("$zlink.actor.unbound"::equals).count());
        runtime.notifyDisconnectedAll().toCompletableFuture().join();
    }

    @Test
    void closeCurrentBindingUsesOnlyExactIdentityAndTransportTerminal() {
        FakeStream stream = new FakeStream();
        var runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        long generation = stream.nativeBindingGeneration;
        var session =
                new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                        RoutingId.from("session-owner"),
                        3,
                        "session-owner",
                        3,
                        SESSION,
                        generation);
        var request = new ZLinkServiceM6BWireCodec.BoundSessionClose(17, "actor-1", 7, session);
        var transport = new CompletableFuture<Void>();
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        var closeStarted = new CompletableFuture<Void>();
        java.util.function.IntFunction<CompletionStage<Void>> close =
                actorSlot -> {
                    closes.incrementAndGet();
                    closeStarted.complete(null);
                    return transport;
                };
        for (var stale :
                List.of(
                        new ZLinkServiceM6BWireCodec.BoundSessionClose(17, "other", 7, session),
                        new ZLinkServiceM6BWireCodec.BoundSessionClose(17, "actor-1", 8, session),
                        new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                17,
                                request.actorId(),
                                request.objectGeneration(),
                                new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                        session.sessionOwnerNodeRid(),
                                        3,
                                        session.sessionOwnerId(),
                                        3,
                                        SESSION,
                                        generation + 1)))) {
            var error =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.closeCurrentBinding(stale, () -> true, close)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
            assertEquals(0, closes.get());
        }
        assertThrows(
                CompletionException.class,
                () ->
                        runtime.closeCurrentBinding(request, () -> false, close)
                                .toCompletableFuture()
                                .join());
        var pending = runtime.closeCurrentBinding(request, () -> true, close).toCompletableFuture();
        closeStarted.orTimeout(2, java.util.concurrent.TimeUnit.SECONDS).join();
        assertEquals(1, closes.get());
        assertFalse(pending.isDone());
        transport.complete(null);
        pending.join();
        assertTrue(runtime.find("actor-1").isPresent(), "close request must not separately unbind");
    }

    @Test
    void exactCloseReachesTransportUntilPhysicalDisconnectRetiresTheBinding() throws Exception {
        var stream = new FakeStream();
        var runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var session =
                new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                        RoutingId.from("session-owner"),
                        3,
                        "session-owner",
                        3,
                        SESSION,
                        stream.nativeBindingGeneration);
        var request = new ZLinkServiceM6BWireCodec.BoundSessionClose(17, "actor-1", 7, session);
        var stale = new ZLinkServiceM6BWireCodec.BoundSessionClose(18, "actor-1", 8, session);
        var callback = new CompletableFuture<List<Message>>();
        stream.pendingDisconnectNotification = callback;
        var disconnected = runtime.notifyDisconnectedAll().toCompletableFuture();
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        java.util.function.IntFunction<CompletionStage<Void>> close =
                actorSlot -> {
                    closes.incrementAndGet();
                    return CompletableFuture.completedFuture(null);
                };

        try {
            stream.disconnectNotificationSubmitted.get(5, TimeUnit.SECONDS);
            assertEquals(1, stream.disconnectNotifications);
            assertFalse(disconnected.isDone());
            var mismatch =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.closeCurrentBinding(stale, () -> true, close)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, mismatch.getCause()).kind());
            assertEquals(0, closes.get());
            runtime.closeCurrentBinding(request, () -> true, close)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertFalse(disconnected.isDone());
        } finally {
            callback.complete(List.of(Message.from(stream.disconnectReply)));
        }

        disconnected.get(5, TimeUnit.SECONDS);
        var retired =
                assertThrows(
                        CompletionException.class,
                        () ->
                                runtime.closeCurrentBinding(request, () -> true, close)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, retired.getCause()).kind());
        assertEquals(1, closes.get());
    }

    @Test
    void sameSessionMixedSendAndRequestPreserveAcceptedSequence() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        ZLinkStreamHeader request = new ZLinkStreamHeader("MixedRelay", Map.of(), Optional.of(1L));
        ZLinkStreamHeader send = header("MixedRelay");
        runtime.enterRelayDispatch(request);
        try {
            actor.relay(ZLinkMessage.empty()).toCompletableFuture().join();
        } finally {
            runtime.exitRelayDispatch();
        }
        for (int iteration = 0; iteration < MIXED_RELAY_ATTEMPTS; iteration++) {
            CompletableFuture<Void> start = new CompletableFuture<>();
            CompletableFuture<?>[] submitted = new CompletableFuture<?>[MIXED_PARALLEL_RELAYS];
            for (int index = 0; index < submitted.length; index++) {
                ZLinkStreamHeader selected = index % 2 == 0 ? send : request;
                submitted[index] =
                        start.thenComposeAsync(
                                        ignored -> {
                                            runtime.enterRelayDispatch(selected);
                                            try {
                                                return actor.relay(ZLinkMessage.empty());
                                            } finally {
                                                runtime.exitRelayDispatch();
                                            }
                                        })
                                .toCompletableFuture();
            }
            start.complete(null);
            CompletableFuture.allOf(submitted).join();
        }
        assertEquals(
                1 + MIXED_RELAY_ATTEMPTS * MIXED_PARALLEL_RELAYS, stream.relaySequences.size());
        for (int index = 0; index < stream.relaySequences.size(); index++) {
            assertEquals((long) index + 1, stream.relaySequences.get(index));
        }
    }

    @Test
    void physicalDisconnectCleanupDoesNotSubmitActorUnbound() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();

        stream.close();
        runtime.notifyDisconnectedAll().toCompletableFuture().join();

        assertTrue(runtime.bound().isEmpty());
        assertTrue(stream.closed);
        assertEquals(
                List.of("$zlink.actor.bound", "$zlink.actor.generation"), stream.controlNames());
        assertEquals(1, stream.disconnectNotifications);
    }

    @Test
    void notifyDisconnectedAllHoldsDisconnectUntilAcceptedPacketsComplete() throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();

        var acceptedPackets = new CompletableFuture<Void>();
        var forcedStop = new CompletableFuture<Void>();
        CompletableFuture<Void> disconnected =
                runtime.notifyDisconnectedAll(acceptedPackets, Duration.ofSeconds(5), forcedStop)
                        .toCompletableFuture();

        assertFalse(disconnected.isDone());
        assertEquals(0, stream.disconnectNotifications);
        assertEquals(1, acceptedPackets.getNumberOfDependents());

        acceptedPackets.complete(null);
        disconnected.get(2, TimeUnit.SECONDS);

        assertEquals(1, stream.disconnectNotifications);
        assertTrue(runtime.bound().isEmpty());
    }

    @ParameterizedTest
    @EnumSource(ZLinkStreamCodec.class)
    void disconnectSenderUsesBindingOwnerSnapshotAndCanonicalPacket(ZLinkStreamCodec defaultCodec)
            throws Exception {
        var golden =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(getClass().getResourceAsStream("/session-disconnected-v1.json"));
        for (var entry : golden.path("canonical")) {
            var ownerRid =
                    new java.util.concurrent.atomic.AtomicReference<>(
                            RoutingId.from(
                                    java.util.HexFormat.of()
                                            .parseHex(
                                                    entry.path("sessionOwnerNodeRidHex")
                                                            .asText())));
            var lifecycle =
                    new java.util.concurrent.atomic.AtomicLong(
                            Long.parseUnsignedLong(
                                    entry.path("sessionOwnerNodeGeneration").asText()));
            long binding = Long.parseUnsignedLong(entry.path("bindingGeneration").asText());
            var owner =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, arguments) ->
                                            switch (method.getName()) {
                                                case "routingId" -> ownerRid.get();
                                                case "localNodeGeneration" -> lifecycle.get();
                                                default ->
                                                        throw new UnsupportedOperationException(
                                                                method.getName());
                                            });
            FakeStream stream = new FakeStream();
            var runtime =
                    new ZLinkSessionActorsRuntime(
                            owner,
                            stream,
                            SESSION,
                            null,
                            new RawSerializer(),
                            null,
                            true,
                            defaultCodec,
                            null,
                            Duration.ofSeconds(1),
                            () -> binding,
                            null,
                            () -> true,
                            Map.of(MESH, owner),
                            ignored -> {});
            stream.runtime = runtime;
            stream.nativeBindingGeneration = binding;
            var actor =
                    runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A))
                            .toCompletableFuture()
                            .join();
            ownerRid.set(RoutingId.from("replacement-owner"));
            lifecycle.set(5L);
            actor.notifyDisconnected().toCompletableFuture().join();
            assertEquals("zlink.framework.actor.session_disconnected", stream.disconnectPacketName);
            assertEquals(ZLinkStreamCodec.RAW, stream.disconnectCodec);
            org.junit.jupiter.api.Assertions.assertArrayEquals(
                    java.util.HexFormat.of().parseHex(entry.path("hex").asText()),
                    stream.disconnectBody);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "error", "malformed"})
    void disconnectSenderChecksTerminalWithoutDecodingSuccessBody(String terminal) {
        FakeStream stream = new FakeStream();
        var serializer =
                new ZLinkMessageSerializer() {
                    @Override
                    public <T> ZLinkEncodedPayload serialize(T value) {
                        return new RawSerializer().serialize(value);
                    }

                    @Override
                    public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
                        throw new AssertionError(
                                "Session owner must not deserialize a disconnect reply body");
                    }
                };
        var spotNode = authoritySpotNode(Map.of());
        var runtime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        SESSION,
                        null,
                        serializer,
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        new ZLinkLocationOptions().sessionRelocationSealTimeout(),
                        new AtomicLong()::incrementAndGet,
                        null,
                        () -> true,
                        Map.of(MESH, spotNode),
                        ignored -> {});
        stream.runtime = runtime;
        var actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        if (terminal.equals("malformed")) {
            stream.disconnectReply = new byte[] {1};
        } else {
            var header =
                    new ZLinkStreamHeader(
                            terminal.equals("error")
                                    ? ZLinkStreamMessageKind.ERROR
                                    : ZLinkStreamMessageKind.RESPONSE,
                            terminal.equals("error") ? ZLinkStreamCodec.JSON : ZLinkStreamCodec.RAW,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.of(1L),
                            "",
                            Map.of());
            byte[] body =
                    terminal.equals("error")
                            ? systems.zlink.framework.runtime.internal.streams
                                    .ZLinkStreamErrorPayload.encode(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.REJECTED,
                                            "disconnect callback failure"))
                            : new byte[] {(byte) 0xff, 0};
            stream.disconnectReply = ZLinkStreamFrameCodec.encode(header, body);
        }
        if (terminal.equals("success")) {
            actor.notifyDisconnected().toCompletableFuture().join();
            assertEquals(0, stream.disconnectedPeers);
        } else {
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> actor.notifyDisconnected().toCompletableFuture().join());
            var cause = failure.getCause();
            while (cause instanceof CompletionException && cause.getCause() != null)
                cause = cause.getCause();
            var framework = assertInstanceOf(ZLinkFrameworkException.class, cause);
            assertEquals(
                    terminal.equals("error")
                            ? ZLinkFrameworkErrorKind.REJECTED
                            : ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    framework.kind());
        }
        assertEquals(List.of("actor-1"), stream.unbinds);
        assertTrue(runtime.bound().isEmpty());
        actor.notifyDisconnected().handle((ignored, error) -> null).toCompletableFuture().join();
        assertEquals(
                1,
                stream.disconnectNotifications,
                "terminal failure must not resubmit the notification");
    }

    @Test
    void logicalUnboundSubmissionFailureIsReportedAfterBindingRemoval() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        List<java.util.logging.LogRecord> failures = new ArrayList<>();
        java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger(ZLinkSessionActorsRuntime.class.getName());
        java.util.logging.Handler listener =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getThrown() != null) failures.add(record);
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(listener);
        try {
            stream.controlAvailable = false;
            actor.notifyDisconnected().toCompletableFuture().join();

            assertTrue(runtime.bound().isEmpty());
            assertEquals(1, failures.size());
        } finally {
            logger.removeHandler(listener);
        }
    }

    @Test
    void equalDispatchValuesInDifferentSessionsKeepTheirRelayHeadersUntilCompletion() {
        FakeStream firstStream = new FakeStream();
        FakeStream secondStream = new FakeStream();
        var firstRuntime = runtime(firstStream);
        var secondRuntime = runtime(secondStream);
        var firstActor =
                firstRuntime
                        .bind(new ActorRef("actor-1", 7, MESH, NODE_A))
                        .toCompletableFuture()
                        .join();
        var secondActor =
                secondRuntime
                        .bind(new ActorRef("actor-2", 8, MESH, NODE_B))
                        .toCompletableFuture()
                        .join();
        var firstDispatch =
                new systems.zlink.framework.streams.ZLinkSessionDispatchContext(
                        "Play", Map.of(), true, null);
        var secondDispatch =
                new systems.zlink.framework.streams.ZLinkSessionDispatchContext(
                        "Play", Map.of(), true, null);

        var firstHeader =
                new ZLinkStreamHeader("Play", Map.of(), Optional.of(1L))
                        .withCorrelationId("11111111111111111111111111111111");
        var secondHeader =
                new ZLinkStreamHeader("Play", Map.of(), Optional.of(2L))
                        .withCorrelationId("22222222222222222222222222222222");
        firstStream.pendingBoundRequest =
                CompletableFuture.completedFuture(
                        List.of(
                                Message.from(
                                        ZLinkStreamFrameCodec.encode(
                                                ZLinkStreamHeader.createResponse(
                                                        firstHeader,
                                                        ZLinkStreamCodec.RAW,
                                                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                                        "",
                                                        Map.of()),
                                                new byte[0]))));
        secondStream.pendingBoundRequest =
                CompletableFuture.completedFuture(
                        List.of(
                                Message.from(
                                        ZLinkStreamFrameCodec.encode(
                                                ZLinkStreamHeader.createResponse(
                                                        secondHeader,
                                                        ZLinkStreamCodec.RAW,
                                                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                                        "",
                                                        Map.of()),
                                                new byte[0]))));
        firstRuntime.enterRelayDispatch(firstDispatch, firstHeader);
        firstRuntime.exitRelayDispatch();
        secondRuntime.enterRelayDispatch(secondDispatch, secondHeader);
        secondRuntime.exitRelayDispatch();
        try {
            firstActor.relay(firstDispatch, ZLinkMessage.empty()).toCompletableFuture().join();
            assertEquals(Optional.of(1L), firstStream.relayHeaders.getLast().requestSequence());
            assertEquals(
                    firstHeader.correlationId(),
                    firstStream.relayHeaders.getLast().correlationId());
            firstRuntime.exitRelayDispatch(firstDispatch);
            secondActor.relay(secondDispatch, ZLinkMessage.empty()).toCompletableFuture().join();
            assertEquals(Optional.of(2L), secondStream.relayHeaders.getLast().requestSequence());
            assertEquals(
                    secondHeader.correlationId(),
                    secondStream.relayHeaders.getLast().correlationId());
            secondRuntime.exitRelayDispatch(secondDispatch);
            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    secondActor
                                            .relay(secondDispatch, ZLinkMessage.empty())
                                            .toCompletableFuture()
                                            .join());
            assertInstanceOf(IllegalStateException.class, failure.getCause());
        } finally {
            firstRuntime.exitRelayDispatch(firstDispatch);
            secondRuntime.exitRelayDispatch(secondDispatch);
        }
    }

    @Test
    void relayUsesTheStoredBindingWithoutHiddenRebind() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        assertEquals(1, stream.binds.size());

        runtime.enterRelayDispatch(header("Play"));
        try {
            actor.relay(
                            ZLinkMessage.fromEncoded(
                                    ZLinkEncodedPayload.from(
                                            "payload".getBytes(StandardCharsets.UTF_8)),
                                    new RawSerializer()))
                    .toCompletableFuture()
                    .join();
        } finally {
            runtime.exitRelayDispatch();
        }

        assertEquals(List.of("actor-1"), stream.binds);
        assertEquals(1, stream.relays.size());
    }

    private static final RoutingId SESSION = RoutingId.from("session-a");
    private static final RoutingId NODE_A = RoutingId.from("actor-node-a");
    private static final RoutingId NODE_B = RoutingId.from("actor-node-b");
    private static final RoutingId NODE_C = RoutingId.from("actor-node-c");
    private static final String MESH = "game";
    private static final long BINDING_GENERATION = 6_001;

    @Test
    void bindingIssuesStableNonReusableSlotsAndOrdersLifecycleControls() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);

        ZLinkSessionActor first =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        assertEquals(
                List.of("$zlink.actor.bound", "$zlink.actor.generation"), stream.controlNames());
        org.junit.jupiter.api.Assertions.assertArrayEquals(
                new byte[] {1, 0, 1, 0, 1}, stream.controls.get(1).payload());
        ZLinkSessionActor same =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        runtime.bind(new ActorRef("actor-2", 8, MESH, NODE_B)).toCompletableFuture().join();

        assertSame(first, same);
        assertEquals(
                List.of(
                        "$zlink.actor.bound",
                        "$zlink.actor.generation",
                        "$zlink.actor.bound",
                        "$zlink.actor.generation"),
                stream.controlNames());
        assertEquals(
                List.of(
                        "prepare:actor-1",
                        "framework-visible:actor-1",
                        "control:$zlink.actor.bound",
                        "framework-visible:actor-1",
                        "control:$zlink.actor.generation",
                        "publish-visible:actor-1",
                        "publish:actor-1",
                        "prepare:actor-2",
                        "framework-visible:actor-2",
                        "control:$zlink.actor.bound",
                        "framework-visible:actor-2",
                        "control:$zlink.actor.generation",
                        "publish-visible:actor-2",
                        "publish:actor-2"),
                stream.bindingEvents);
        assertEquals(1, stream.controlSlot(0));
        assertEquals(1, stream.controlSlot(1));
        assertEquals(2, stream.controlSlot(2));
        assertEquals(2, stream.controlSlot(3));

        first.notifyDisconnected().toCompletableFuture().join();

        assertEquals(
                List.of(
                        "$zlink.actor.bound",
                        "$zlink.actor.generation",
                        "$zlink.actor.bound",
                        "$zlink.actor.generation",
                        "$zlink.actor.unbound"),
                stream.controlNames());
        assertEquals(0, stream.disconnectedPeers);
        assertEquals(1, stream.controlSlot(4));
        assertTrue(runtime.findBySlot(1).isEmpty());
        assertEquals("actor-2", runtime.findBySlot(2).orElseThrow().actorId());
    }

    @Test
    void throwingUdpBoundAdmissionLeavesNoPublishedBinding() {
        var failure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
        FakeStream stream = new FakeStream();
        stream.boundAdmissionFailure = failure;
        ZLinkSessionActorsRuntime runtime = runtime(stream);

        CompletionException rejected =
                assertThrows(
                        CompletionException.class,
                        () ->
                                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A))
                                        .toCompletableFuture()
                                        .join());
        assertSame(failure, rejected.getCause());
        assertTrue(runtime.bound().isEmpty());
        assertTrue(runtime.findBySlot(1).isEmpty());
        assertTrue(stream.nativePublished.isEmpty());
        assertEquals(List.of("actor-1"), stream.unbinds);
    }

    @Test
    void exhaustedActorSlotsRejectOnlyTheNewBinding() throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor existing =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        runtime.nextActorSlot = 0x10000;

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                runtime.bind(new ActorRef("actor-2", 8, MESH, NODE_B))
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        assertEquals(List.of(existing), runtime.bound());
    }

    @Test
    void failedBoundControlPhysicalTerminalLeavesNoPublishedBinding() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        stream.controlAvailable = false;

        assertThrows(
                CompletionException.class,
                () ->
                        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A))
                                .toCompletableFuture()
                                .join());

        assertTrue(runtime.bound().isEmpty());
        assertTrue(runtime.findBySlot(1).isEmpty());
        assertTrue(stream.nativePublished.isEmpty());
    }

    @Test
    void command36QueuedAtBoundAdmissionSeesThePublishedBinding() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 9, 4))));
        stream.observeCommand36DuringBoundAdmission = true;

        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        Command36Observation observation = stream.command36Observation.join();

        assertTrue(observation.accepted());
        assertTrue(observation.nativePublished());
    }

    private static ZLinkSessionActorsRuntime sessionWithStreamLane(FakeStream stream) {
        return sessionWithStreamLane(stream, new ZLinkStreamBindingIndex(new ZLinkStateLane()));
    }

    private static ZLinkSessionActorsRuntime sessionWithStreamLane(
            FakeStream stream, ZLinkStreamBindingIndex index) {
        return sessionWithStreamLane(stream, index, null);
    }

    private static ZLinkSessionActorsRuntime sessionWithStreamLane(
            FakeStream stream, ZLinkStreamBindingIndex index, ZLinkActorRuntime actors) {
        var spotNode = authoritySpotNode(Map.of());
        var runtime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        SESSION,
                        actors,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofSeconds(30),
                        new java.util.concurrent.atomic.AtomicLong()::incrementAndGet,
                        index,
                        () -> true,
                        Map.of(MESH, spotNode),
                        ignored -> {});
        stream.runtime = runtime;
        return runtime;
    }

    private static ZLinkServiceM6BWireCodec.BoundSessionClose sessionClose(long generation) {
        var session =
                new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                        RoutingId.from("session-owner"),
                        3,
                        "session-owner",
                        3,
                        SESSION,
                        generation);
        return new ZLinkServiceM6BWireCodec.BoundSessionClose(17, "actor-1", 7, session);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void disconnectAfterBoundControlsBeforeRoutePublicationNotifiesAndUnbindsOnce(
            boolean prepared) {
        var stream = new FakeStream();
        var runtime = sessionWithStreamLane(stream);
        stream.prepared = prepared;
        stream.nativeBindingGeneration = 0;
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture();
        stream.bindSubmitted.join();
        if (!prepared) stream.nativeBindingGeneration = BINDING_GENERATION;
        stream.onPublication =
                () -> {
                    assertEquals(
                            List.of("$zlink.actor.bound", "$zlink.actor.generation"),
                            stream.controlNames());
                    // Retirement and the following route publication share one FIFO lane.
                    runtime.retireBoundSessionPushes();
                };
        accepted.complete(null);
        assertThrows(CompletionException.class, binding::join);
        assertEquals(Set.of("actor-1"), stream.nativePublished);
        assertTrue(stream.unbinds.isEmpty());
        assertFalse(push(runtime, boundSend(NODE_A, 3, 9, 4), "late"));

        runtime.notifyDisconnectedAll().toCompletableFuture().join();
        assertEquals(1, stream.disconnectNotifications);
        assertEquals(List.of("actor-1"), stream.unbinds);
        assertTrue(runtime.bound().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lateNativeInstallationIsReleasedOnceAfterDiscard(boolean cancel) throws Exception {
        var stream = new FakeStream();
        stream.nativeBindingGeneration = 0;
        var installation = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = installation;
        var runtime = sessionWithStreamLane(stream);
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture();
        stream.bindSubmitted.get(5, TimeUnit.SECONDS);
        if (cancel) {
            assertTrue(binding.cancel(false));
        } else {
            runtime.notifyDisconnectedAll().toCompletableFuture().join();
            assertThrows(CompletionException.class, binding::join);
        }
        assertFalse(installation.isDone());
        assertTrue(stream.unbinds.isEmpty());
        stream.nativeBindingGeneration = BINDING_GENERATION;
        assertTrue(installation.complete(null));
        stream.unbound.get(5, TimeUnit.SECONDS);
        runtime.notifyDisconnectedAll().toCompletableFuture().join();
        assertEquals(List.of("actor-1"), stream.unbinds);
        assertTrue(runtime.bound().isEmpty());
    }

    @Test
    void lateInstallationCannotUnbindPublishedReplacement() throws Exception {
        var stream = new FakeStream();
        stream.nativeBindingGeneration = 0;
        var first = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = first;
        var runtime = sessionWithStreamLane(stream);
        var target = new ActorRef("actor-1", 7, MESH, NODE_A);
        var binding = runtime.bind(target).toCompletableFuture();
        stream.bindSubmitted.get(5, TimeUnit.SECONDS);
        assertTrue(binding.cancel(false));
        awaitTransitionEnd(runtime);

        stream.bindingAcknowledgement = CompletableFuture.completedFuture(null);
        stream.nativeBindingGeneration = BINDING_GENERATION + 1;
        var replacement = runtime.bind(target).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertTrue(first.complete(null));
        assertSame(replacement, runtime.find("actor-1").orElseThrow());
        assertTrue(stream.unbinds.isEmpty());
        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 4, 7, BINDING_GENERATION + 1), "B"));
        runtime.notifyDisconnectedAll().toCompletableFuture().join();
        assertEquals(List.of("actor-1"), stream.unbinds);
    }

    private static void awaitTransitionEnd(ZLinkSessionActorsRuntime runtime) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (runtime.hasBindingTransition("actor-1")) {
            if (System.nanoTime() > deadline) fail("binding transition did not finish");
            Thread.onSpinWait();
        }
    }

    private static void awaitNoBindings(ZLinkSessionActorsRuntime runtime) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!runtime.bound().isEmpty()) {
            if (System.nanoTime() > deadline) fail("Session binding cleanup did not finish");
            Thread.onSpinWait();
        }
    }

    private static void awaitDependent(CompletableFuture<?> future) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (future.getNumberOfDependents() == 0) {
            if (System.nanoTime() > deadline) fail("future dependent was not attached");
            Thread.onSpinWait();
        }
    }

    @ParameterizedTest
    @CsvSource({"true, false", "false, false", "true, true", "false, true"})
    void discardedOwnerTokenClearsOnlyItsOwnSession(boolean cancel, boolean rebind)
            throws Exception {
        var actors =
                ZLinkActorRelocationStagingTest.runtime(
                        new java.util.concurrent.atomic.AtomicInteger());
        actors.setMeshName(MESH);
        var prepared =
                actors.prepareRelocatedActor(
                                actors.meshName,
                                "actor-1",
                                "probe",
                                new byte[0],
                                false,
                                null,
                                () -> false,
                                ZLinkActorRelocationStagingTest.targetRef("actor-1"))
                        .toCompletableFuture()
                        .join();
        var actor = actors.publishPreparedTransferredActor(prepared).toCompletableFuture().join();
        actors.completePreparedTransferredActor(prepared);
        var stream = new FakeStream();
        var runtime =
                sessionWithStreamLane(
                        stream, new ZLinkStreamBindingIndex(new ZLinkStateLane()), actors);
        var stored = new CompletableFuture<Long>();
        var delayed = new CompletableFuture<Long>();
        runtime.sessionBinder =
                (target, session, node, id, validate) ->
                        actors.bindSession(target, session, node, id, validate)
                                .thenCompose(
                                        token -> {
                                            stored.complete(token);
                                            return delayed;
                                        });
        var binding = runtime.bind(actor).toCompletableFuture();
        long token = stored.get(5, TimeUnit.SECONDS);
        assertTrue(actors.hasBoundSession(actor));
        if (cancel) {
            assertTrue(binding.cancel(false));
        } else {
            runtime.notifyDisconnectedAll().toCompletableFuture().join();
            assertThrows(CompletionException.class, binding::join);
        }
        stream.unbound.get(5, TimeUnit.SECONDS);
        awaitTransitionEnd(runtime);
        assertTrue(actors.hasBoundSession(actor));
        if (!rebind) {
            awaitDependent(delayed);
            assertTrue(delayed.complete(token));
            // The owner processes this stale clear after the token rollback.
            assertFalse(actors.clearSessionBinding(actor, token).toCompletableFuture().join());
            assertFalse(actors.hasBoundSession(actor));
        }

        var next = new FakeStream();
        next.nativeBindingGeneration = BINDING_GENERATION + 1;
        var successor =
                sessionWithStreamLane(
                        next, new ZLinkStreamBindingIndex(new ZLinkStateLane()), actors);
        successor.bind(actor).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var current = actor.context().boundSession();
        if (rebind) {
            awaitDependent(delayed);
            assertTrue(delayed.complete(token));
        }
        assertFalse(actors.clearSessionBinding(actor, token).toCompletableFuture().join());
        assertTrue(actors.hasBoundSession(actor));
        assertSame(current, actor.context().boundSession());
        assertTrue(successor.find("actor-1").isPresent());
        successor.notifyDisconnectedAll().toCompletableFuture().join();
        actors.closeAsync().toCompletableFuture().join();
    }

    @ParameterizedTest
    @ValueSource(strings = {"failure", "cancel", "disconnect"})
    void managedBindingRollsBackBeforeInstallation(String outcome) throws Exception {
        var actors =
                ZLinkActorRelocationStagingTest.runtime(
                        new java.util.concurrent.atomic.AtomicInteger());
        actors.setMeshName(MESH);
        var prepared =
                actors.prepareRelocatedActor(
                                actors.meshName,
                                "actor-1",
                                "probe",
                                new byte[0],
                                false,
                                null,
                                () -> false,
                                ZLinkActorRelocationStagingTest.targetRef("actor-1"))
                        .toCompletableFuture()
                        .join();
        var actor = actors.publishPreparedTransferredActor(prepared).toCompletableFuture().join();
        var stream = new FakeStream();
        stream.prepared = true;
        stream.nativeBindingGeneration = 0;
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        var runtime =
                sessionWithStreamLane(
                        stream, new ZLinkStreamBindingIndex(new ZLinkStateLane()), actors);
        var binding = runtime.bind(actor).toCompletableFuture();
        stream.bindSubmitted.get(5, TimeUnit.SECONDS);
        if (!outcome.equals("failure")) {
            // Publishing another actor holds the owner turn while bindSession waits behind it.
            var other =
                    actors.prepareRelocatedActor(
                                    actors.meshName,
                                    "other",
                                    "probe",
                                    new byte[0],
                                    false,
                                    null,
                                    () -> false,
                                    ZLinkActorRelocationStagingTest.targetRef("other"))
                            .toCompletableFuture()
                            .join();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            actors.setCountChanged(
                    () -> {
                        entered.countDown();
                        assertTrue(await(release));
                    });
            var publication =
                    CompletableFuture.runAsync(
                            () ->
                                    actors.publishPreparedTransferredActor(other)
                                            .toCompletableFuture()
                                            .join());
            try {
                assertTrue(await(entered));
                accepted.complete(null);
                stream.registered.get(5, TimeUnit.SECONDS);
                if (outcome.equals("cancel")) {
                    assertTrue(binding.cancel(false));
                } else {
                    runtime.notifyDisconnectedAll().toCompletableFuture().join();
                    assertThrows(CompletionException.class, binding::join);
                }
                stream.unbound.get(5, TimeUnit.SECONDS);
            } finally {
                release.countDown();
                publication.get(5, TimeUnit.SECONDS);
                actors.setCountChanged(null);
            }
            actors.discardPreparedTransferredActor(other).toCompletableFuture().join();
            actors.discardPreparedTransferredActor(prepared).toCompletableFuture().join();
        } else {
            actors.discardPreparedTransferredActor(prepared).toCompletableFuture().join();
            accepted.complete(null);
            assertThrows(CompletionException.class, binding::join);
        }
        runtime.notifyDisconnectedAll().toCompletableFuture().join();
        assertEquals(List.of("actor-1"), stream.unbinds);
        assertTrue(runtime.bound().isEmpty());
    }

    @Test
    void sessionBindingDeliversOrderedEgressOnActivation() {
        var stream = new FakeStream();
        var runtime = sessionWithStreamLane(stream);
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A));
        stream.bindSubmitted.join();
        var command = boundSend(NODE_A, 3, 9, 4);
        var first = runtime.acceptBoundSessionSendAsync(command, outboundPayload("A"));
        var second = runtime.acceptBoundSessionSendAsync(command, outboundPayload("B"));
        var terminal =
                runtime.closeCurrentBinding(
                                sessionClose(BINDING_GENERATION),
                                () -> true,
                                slot -> {
                                    stream.boundPushes.add("close");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        assertFalse(push(runtime, boundSend(NODE_A, 3, 9, 4, 7, BINDING_GENERATION + 1), "X"));
        assertFalse(terminal.isDone());
        assertTrue(stream.boundPushes.isEmpty());
        stream.onPublication = () -> stream.boundPushes.add("bound");
        accepted.complete(null);
        binding.toCompletableFuture().join();
        terminal.join();
        assertTrue(first.toCompletableFuture().join());
        assertTrue(second.toCompletableFuture().join());
        assertEquals(List.of("bound", "A", "B", "close"), stream.boundPushes);
        assertEquals(
                List.of("$zlink.actor.bound", "$zlink.actor.generation"), stream.controlNames());
    }

    @Test
    void sessionBindingPreservesSubmissionOrderThroughPublication() {
        var stream = new FakeStream();
        var runtime = sessionWithStreamLane(stream);
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A));
        stream.bindSubmitted.join();
        var command = boundSend(NODE_A, 3, 9, 4);
        var first = runtime.acceptBoundSessionSendAsync(command, outboundPayload("A"));
        var second = runtime.acceptBoundSessionSendAsync(command, outboundPayload("B"));
        stream.onPublication =
                () -> {
                    assertTrue(runtime.find("actor-1").isPresent());
                    runtime.acceptBoundSessionSendAsync(command, outboundPayload("C"));
                };
        accepted.complete(null);
        binding.toCompletableFuture().join();
        assertTrue(push(runtime, command, "D"));
        assertTrue(first.toCompletableFuture().join());
        assertTrue(second.toCompletableFuture().join());
        assertEquals(List.of("A", "B", "C", "D"), stream.boundPushes);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "failure",
                "cancel",
                "retire",
                "disconnect",
                "timeout",
                "replace",
                "generation",
                "reject",
                "admission"
            })
    void sessionBindingReleasesEgressWhenActivationEnds(String outcome) throws Exception {
        var stream = new FakeStream();
        var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());
        var runtime = sessionWithStreamLane(stream, index);
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        var admission = new CompletableFuture<Void>();
        if (outcome.equals("admission")) stream.boundAdmission = admission;
        if (outcome.equals("reject")) {
            stream.boundAdmissionFailure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
        }
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture();
        stream.bindSubmitted.join();
        var command = boundSend(NODE_A, 3, 9, 4);
        var first = runtime.acceptBoundSessionSendAsync(command, outboundPayload("A"));
        var second = runtime.acceptBoundSessionSendAsync(command, outboundPayload("B"));
        var closeReplies = new java.util.concurrent.atomic.AtomicInteger();
        var terminal =
                runtime.closeCurrentBinding(
                                sessionClose(BINDING_GENERATION),
                                () -> true,
                                slot -> {
                                    stream.boundPushes.add("close");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        var reply = terminal.whenComplete((value, error) -> closeReplies.incrementAndGet());
        assertFalse(push(runtime, boundSend(NODE_A, 3, 9, 4, 8, BINDING_GENERATION), "X"));
        assertFalse(terminal.isDone());
        switch (outcome) {
            case "reject" -> accepted.complete(null);
            case "admission" -> {
                accepted.complete(null);
                stream.admissionStarted.get(5, TimeUnit.SECONDS);
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(second.toCompletableFuture().isDone());
                assertFalse(terminal.isDone());
                assertTrue(stream.boundPushes.isEmpty());
                var duplicate =
                        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A))
                                .toCompletableFuture();
                assertFalse(duplicate.isDone());
                admission.completeExceptionally(new IllegalStateException("rejected"));
                assertThrows(CompletionException.class, duplicate::join);
            }
            case "failure" -> accepted.completeExceptionally(new IllegalStateException("rejected"));
            case "cancel" -> assertTrue(binding.cancel(false));
            case "retire" -> runtime.retireBoundSessionPushes().toCompletableFuture().join();
            case "disconnect" -> runtime.notifyDisconnectedAll().toCompletableFuture().join();
            case "generation" -> {
                stream.nativeBindingGeneration++;
                accepted.complete(null);
            }
            case "replace" -> {
                var other = new FakeStream();
                other.nativeBindingGeneration = BINDING_GENERATION + 1;
                var replacement = sessionWithStreamLane(other, index);
                replacement
                        .bind(new ActorRef("actor-1", 7, MESH, NODE_B))
                        .toCompletableFuture()
                        .join();
                var active = boundSend(NODE_B, 3, 9, 4, 7, BINDING_GENERATION + 1);
                assertTrue(push(replacement, active, "C"));
                assertEquals(List.of("C"), other.boundPushes);
            }
            case "timeout" ->
                    accepted.completeExceptionally(new java.util.concurrent.TimeoutException());
            default -> throw new AssertionError(outcome);
        }
        assertFalse(first.toCompletableFuture().join());
        assertFalse(second.toCompletableFuture().join());
        assertThrows(CompletionException.class, reply::join);
        accepted.complete(null);
        assertEquals(1, closeReplies.get());
        if (outcome.equals("cancel")) {
            assertTrue(binding.isCancelled());
        } else {
            assertThrows(CompletionException.class, binding::join);
        }
        assertFalse(push(runtime, command, "B"));
        assertTrue(runtime.bound().isEmpty());
        assertTrue(runtime.findBySlot(1).isEmpty());
        assertTrue(stream.nativePublished.isEmpty());
        if (outcome.equals("admission") || outcome.equals("reject")) {
            assertEquals(List.of("actor-1"), stream.unbinds);
        }
        assertTrue(stream.boundPushes.isEmpty());
    }

    @Test
    void sessionBindingHonorsTheCloseDeadlineAtSubmission() {
        var stream = new FakeStream();
        var runtime = sessionWithStreamLane(stream);
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A));
        stream.bindSubmitted.join();
        var pending = new java.util.concurrent.atomic.AtomicBoolean(true);
        var terminal =
                runtime.closeCurrentBinding(
                                sessionClose(BINDING_GENERATION),
                                () -> true,
                                pending::get,
                                (slot, active) -> {
                                    stream.boundPushes.add("close");
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture();
        assertFalse(push(runtime, boundSend(NODE_A, 3, 9, 4, 8, BINDING_GENERATION), "X"));
        assertFalse(terminal.isDone());
        pending.set(false);
        accepted.complete(null);
        binding.toCompletableFuture().join();
        assertThrows(CompletionException.class, terminal::join);
        assertTrue(stream.boundPushes.isEmpty());
    }

    @Test
    void sessionBindingPreservesEgressOrderAcrossReplacement() {
        var stream = new FakeStream();
        var runtime = sessionWithStreamLane(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var accepted = new CompletableFuture<Void>();
        stream.bindingAcknowledgement = accepted;
        stream.nativeBindingGeneration = BINDING_GENERATION + 1;
        stream.bindSubmitted = new CompletableFuture<>();
        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_B));
        stream.bindSubmitted.join();
        var command = boundSend(NODE_B, 3, 9, 4, 7, BINDING_GENERATION + 1);
        var channel =
                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                        command.actor(), command.expectedBindingGeneration(), 1);
        var other =
                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                        command.actor(), command.expectedBindingGeneration(), 2);
        var original = runtime.acceptBoundSessionSendAsync(channel, outboundPayload("old"));
        var independent = runtime.acceptBoundSessionSendAsync(other, outboundPayload("other"));
        var latest = runtime.acceptBoundSessionSendAsync(channel, outboundPayload("latest"));
        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 4), "current"));
        assertEquals(List.of("current"), stream.boundPushes);
        accepted.complete(null);
        binding.toCompletableFuture().join();
        assertTrue(original.toCompletableFuture().join());
        assertTrue(independent.toCompletableFuture().join());
        assertTrue(latest.toCompletableFuture().join());
        assertEquals(List.of("current", "old", "other", "latest"), stream.boundPushes);
    }

    @Test
    void nativeBindWaitsForTheTargetSessionContextAcknowledgement() {
        FakeStream stream = new FakeStream();
        CompletableFuture<Void> acknowledgement = new CompletableFuture<>();
        stream.bindingAcknowledgement = acknowledgement;
        ZLinkSessionActorsRuntime runtime = runtime(stream);

        var binding = runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A));

        assertFalse(binding.toCompletableFuture().isDone());
        assertTrue(runtime.bound().isEmpty());
        acknowledgement.complete(null);
        binding.toCompletableFuture().join();
    }

    @Test
    void staleStoredRouteFailsOnceWithoutLookupOrHiddenRetry() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        stream.relayFailure = SubmitResult.NOT_FOUND;
        int relaysBeforeFailure = stream.relays.size();

        runtime.enterRelayDispatch(header("Play"));
        try {
            CompletionException completion =
                    assertThrows(
                            CompletionException.class,
                            () -> actor.relay(ZLinkMessage.empty()).toCompletableFuture().join());
            ZLinkFrameworkException error = (ZLinkFrameworkException) completion.getCause();
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, error.kind());
        } finally {
            runtime.exitRelayDispatch();
        }

        assertEquals(1, stream.binds.size());
        assertEquals(relaysBeforeFailure + 1, stream.relays.size());
    }

    @Test
    void rebindFencesTheStaleTokenAndNewGenerationNeedsExplicitBind() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor oldBinding =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        ZLinkSessionActor replacement =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_B)).toCompletableFuture().join();
        assertEquals(2, stream.binds.size());
        assertEquals(List.of(replacement), runtime.bound());

        oldBinding.notifyDisconnected().toCompletableFuture().join();
        assertTrue(stream.unbinds.isEmpty());
        assertEquals(
                0,
                stream.disconnectNotifications,
                "retired binding cleanup is not part of replacement completion");
        assertEquals(NODE_B, replacement.ref().nodeRid());
        assertEquals(7, replacement.ref().objectGeneration());

        ZLinkSessionActor newIncarnation =
                runtime.bind(new ActorRef("actor-1", 8, MESH, NODE_A)).toCompletableFuture().join();
        replacement.notifyDisconnected().toCompletableFuture().join();
        assertTrue(stream.unbinds.isEmpty());
        assertEquals(0, stream.disconnectNotifications);
        assertEquals(8, newIncarnation.ref().objectGeneration());
        assertEquals(List.of(newIncarnation), runtime.bound());
    }

    @Test
    void remoteUnreliablePushUsesCurrentSlotGenerationAndRejectsTheRetiredBinding() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        var first =
                (ZLinkBoundActor)
                        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A))
                                .toCompletableFuture()
                                .join();
        var previous = boundSend(NODE_A, 3, 9, 4);
        var beforeRebind =
                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                        previous.actor(), previous.expectedBindingGeneration(), 255);

        try {
            assertTrue(push(runtime, beforeRebind, "before-rebind"));
            assertEquals(
                    List.of(first.actorSlot(), 255, first.udpGeneration()),
                    stream.lastUnreliablePush);

            stream.nativeBindingGeneration = BINDING_GENERATION + 1;
            var current =
                    (ZLinkBoundActor)
                            runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_B))
                                    .toCompletableFuture()
                                    .join();
            assertFalse(push(runtime, beforeRebind, "stale-push"));
            assertEquals(List.of("before-rebind"), stream.boundPushes);
            var replacement = boundSend(NODE_B, 3, 9, 4, 7, BINDING_GENERATION + 1);
            assertTrue(
                    push(
                            runtime,
                            new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                    replacement.actor(),
                                    replacement.expectedBindingGeneration(),
                                    0),
                            "after-rebind"));
            assertEquals(
                    List.of(current.actorSlot(), 0, current.udpGeneration()),
                    stream.lastUnreliablePush);
            assertEquals(List.of("before-rebind", "after-rebind"), stream.boundPushes);
        } finally {
            runtime.notifyDisconnectedAll().toCompletableFuture().join();
        }
    }

    @Test
    void synchronousDisconnectSubmissionFailureStillUnbindsEveryActor() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor first =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        runtime.bind(new ActorRef("actor-2", 8, MESH, NODE_B)).toCompletableFuture().join();
        var rejected = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
        stream.disconnectSubmissionFailure = rejected;

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () -> runtime.notifyDisconnectedAll().toCompletableFuture().join());

        assertSame(rejected, failure.getCause());
        assertEquals(2, stream.disconnectNotifications);
        assertEquals(Set.of("actor-1", "actor-2"), Set.copyOf(stream.unbinds));
        assertEquals(2, stream.unbinds.size());
        assertTrue(runtime.bound().isEmpty());
        assertTrue(first.notifyDisconnected().toCompletableFuture().isCompletedExceptionally());
        assertEquals(2, stream.disconnectNotifications);
        assertEquals(2, stream.unbinds.size());
    }

    @Test
    void physicalDisconnectUsesTheLifecycleCallbackDeadline() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        stream.pendingDisconnectNotification = new CompletableFuture<>();

        CompletionStage<Void> disconnected = runtime.notifyDisconnectedAll(Duration.ofMillis(25));

        assertThrows(CompletionException.class, () -> disconnected.toCompletableFuture().join());
        assertEquals(1, stream.disconnectNotifications);
        assertTrue(runtime.bound().isEmpty());
    }

    @Test
    void remoteTombstoneTimeoutStillRemovesLocalBindingAfterOneDisconnectCallback() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        stream.unbindFailure =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        "remote binding route did not reply",
                        new ZlinkRequestException(RequestResult.TIMED_OUT));

        assertThrows(
                CompletionException.class,
                () -> runtime.notifyDisconnectedAll().toCompletableFuture().join());

        assertEquals(1, stream.disconnectNotifications);
        assertEquals(List.of("actor-1"), stream.unbinds);
        assertTrue(runtime.bound().isEmpty());
    }

    @Test
    void actorIngressIgnoresStaleGateProjectionForCurrentBinding() throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        corruptIngressGateProjection(runtime, 70, BINDING_GENERATION + 1);

        relay(runtime, actor, "projection-mismatch").toCompletableFuture().join();

        assertEquals("actor-1:projection-mismatch", stream.relays.getLast());
    }

    @Test
    void boundSessionSendAdmitsTheCurrentBindingWhateverItsFenceLifecycleFields() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 9, 4))));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();

        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 400), "lease-advanced"));
        assertTrue(push(runtime, boundSend(NODE_A, 3, 10, 5), "authority-advanced"));
        assertTrue(push(runtime, boundSend(NODE_B, 8, 11, 6), "route-copy-differs"));
        assertEquals(
                List.of("lease-advanced", "authority-advanced", "route-copy-differs"),
                stream.boundPushes);
    }

    @Test
    void boundSessionSendRejectsOnlyAnotherBindingIdentity() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 9, 4))));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();

        assertFalse(
                push(runtime, boundSend(NODE_A, 3, 9, 4, 7, BINDING_GENERATION + 1), "binding"));
        assertFalse(push(runtime, boundSend(NODE_A, 3, 9, 4, 8, BINDING_GENERATION), "object"));
        assertTrue(stream.boundPushes.isEmpty());
    }

    @Test
    void command44ArrivalWinsBeforeADequeuedSealDeadline() throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream, Duration.ofMinutes(1));
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        stream.relocationEntered = () -> entered.complete(null);
        stream.relocationPreparation = release;
        var applied = runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture();
        try {
            entered.get(5, TimeUnit.SECONDS);
            expireRelocationSeal(runtime);
            assertEquals(
                    0,
                    stream.disconnectedPeers,
                    "command 44 arrived before the deadline owner turn; native preparation is"
                            + " outside the seal-arrival deadline");
            release.complete(null);
            applied.join();
            assertEquals(NODE_B, actor.ref().nodeRid());
        } finally {
            release.complete(null);
            applied.handle((ignored, failure) -> null).join();
            runtime.notifyDisconnectedAll().toCompletableFuture().join();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void otherSealSurvivesRouteFailure(boolean alreadyApplying) throws Exception {
        FakeStream stream = new FakeStream();
        var runtime = runtime(stream, Duration.ofMinutes(1));
        var other =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        runtime.bind(new ActorRef("actor-2", 8, MESH, NODE_A)).toCompletableFuture().join();
        var failed = new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 11);
        var first = seal(relocation(), 7, NODE_A, 9);
        var second =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        failed,
                        first.coordinator(),
                        first.senderRole(),
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(NODE_A, "actor-2", 8), 3, 9, 4),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                NODE_A,
                                3,
                                "session-owner",
                                4,
                                SESSION,
                                runtime.boundBindingGeneration("actor-2").orElseThrow()),
                        first.targetNodeRid(),
                        first.targetNodeGeneration());
        assertTrue(runtime.applyRelocationSealCommand(first).toCompletableFuture().join().sealed());
        assertTrue(
                runtime.applyRelocationSealCommand(second).toCompletableFuture().join().sealed());
        var held = relay(runtime, other, "held-other").toCompletableFuture();
        assertFalse(held.isDone());
        var release = new CompletableFuture<Void>();
        stream.relocationPreparation = release;
        var update = route(relocation());
        var pending = alreadyApplying ? runtime.applyRelocationRouteCommand(update) : null;
        var broken =
                new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                        failed,
                        update.coordinator(),
                        update.senderRole(),
                        new ZLinkServiceM6BWireCodec.ActorIdentity("actor-2", 8),
                        second.session(),
                        update.action(),
                        9,
                        10,
                        NODE_B,
                        4,
                        5);
        assertThrows(
                CompletionException.class,
                () -> runtime.applyRelocationRouteCommand(broken).toCompletableFuture().join());
        runtime.applyRelocationRouteCommand(broken).toCompletableFuture().join();
        if (!alreadyApplying) pending = runtime.applyRelocationRouteCommand(update);
        release.complete(null);
        pending.toCompletableFuture().get(5, TimeUnit.SECONDS);
        held.get(5, TimeUnit.SECONDS);
        awaitNoBindings(runtime);
        assertEquals(
                List.of(
                        NODE_B + ":held-other",
                        NODE_B + ":" + ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME),
                stream.otherEvents);
    }

    @Test
    void nativePreparationFailureAfterCommand44CannotLeaveIngressPending() throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream, Duration.ofMinutes(1));
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        var held = relay(runtime, actor, "held-before-native-failure").toCompletableFuture();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        stream.relocationEntered = () -> entered.complete(null);
        stream.relocationPreparation = release;
        var applied = runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture();
        var sealTerminal = currentSealTerminal(runtime);
        try {
            entered.get(5, TimeUnit.SECONDS);
            assertFalse(held.isDone());
            var failure = new IllegalStateException("forced native route failure");
            release.completeExceptionally(failure);
            assertEquals(
                    failure, assertThrows(CompletionException.class, applied::join).getCause());
            stream.sessionCleanup.get(5, TimeUnit.SECONDS);
            assertEquals(1, stream.disconnectedPeers, "accepted commit failure closes its Session");
            assertEquals(
                    1,
                    stream.disconnectNotifications,
                    "accepted commit failure notifies the current binding before cleanup");
            assertTrue(runtime.bound().isEmpty());
            assertThrows(CompletionException.class, held::join);
            expireRelocationSeal(runtime, sealTerminal);
            runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture().join();
            assertEquals(
                    1,
                    stream.disconnectedPeers,
                    "stale deadline and duplicate commit cannot close twice");
            assertEquals(
                    List.of(NODE_B),
                    stream.preparedNodes,
                    "committed target is never compensated to source");
        } finally {
            release.complete(null);
            applied.handle((ignored, failure) -> null).join();
            runtime.notifyDisconnectedAll().toCompletableFuture().join();
            held.handle((ignored, failure) -> null).join();
        }
    }

    @Test
    void currentPushSubmitsBeforeCommand44WhileIngressRemainsSealed() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream, Duration.ofMinutes(1));
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        var held = relay(runtime, actor, "move-after-seal").toCompletableFuture();
        try {
            assertFalse(held.isDone(), "Session ingress remains behind its seal");
            assertTrue(push(runtime, boundSend(NODE_B, 4, 10, 5), "room-view-before-route"));
            assertEquals(
                    List.of("room-view-before-route"),
                    stream.boundPushes,
                    "the ingress seal must not hold current-binding outbound push");
            assertTrue(stream.relays.isEmpty());
        } finally {
            runtime.applyRelocationRouteCommand(abort(relocation)).toCompletableFuture().join();
            held.join();
            runtime.notifyDisconnectedAll().toCompletableFuture().join();
        }
    }

    @Test
    void sealedBindingSubmitsSourceAndTargetPushesBeforeTheRouteCommits() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime =
                runtime(
                        stream,
                        authoritySpotNode(
                                Map.of(
                                        NODE_A, new ActorAuthority(3, 9, 4),
                                        NODE_B, new ActorAuthority(4, 9, 4))));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();

        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 4), "source-while-sealed"));
        assertTrue(push(runtime, boundSend(NODE_B, 4, 9, 4), "target-while-sealed"));
        assertEquals(List.of("source-while-sealed", "target-while-sealed"), stream.boundPushes);

        runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture().join();

        awaitBoundPushes(stream, 2);
        assertEquals(List.of("source-while-sealed", "target-while-sealed"), stream.boundPushes);
    }

    @Test
    void abortedRelocationDoesNotResubmitAlreadyAdmittedPushes() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 9, 4))));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();

        assertTrue(push(runtime, boundSend(NODE_B, 4, 10, 5), "held-first"));
        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 4), "held-second"));
        assertEquals(List.of("held-first", "held-second"), stream.boundPushes);
        runtime.applyRelocationRouteCommand(abort(relocation)).toCompletableFuture().join();

        awaitBoundPushes(stream, 2);
        assertEquals(List.of("held-first", "held-second"), stream.boundPushes);
    }

    @Test
    void asyncBoundSessionSendSubmitsInSessionFifoWithoutWaiting() {
        FakeStream stream = new FakeStream();
        stream.deferBoundPushAdmission = true;
        ZLinkSessionActorsRuntime runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 9, 4))));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();

        CompletionStage<Boolean> first =
                runtime.acceptBoundSessionSendAsync(
                        boundSend(NODE_A, 3, 9, 400), outboundPayload("first"));
        CompletionStage<Boolean> second =
                runtime.acceptBoundSessionSendAsync(
                        boundSend(NODE_A, 3, 9, 400), outboundPayload("second"));

        awaitBoundPushAdmissions(stream, 2);
        assertEquals(List.of("first", "second"), stream.boundPushes);
        assertFalse(first.toCompletableFuture().isDone());
        assertFalse(second.toCompletableFuture().isDone());

        stream.boundPushAdmissions.getFirst().complete(null);
        assertTrue(first.toCompletableFuture().join());
        stream.boundPushAdmissions.getLast().complete(null);
        assertTrue(second.toCompletableFuture().join());
    }

    @Test
    void command42DoesNotRejudgeActorOrSessionAuthorityMirrors() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(30, 90, 40))));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var command = seal(relocation(), 7, NODE_A, 9);

        var reply = runtime.applyRelocationSealCommand(command).toCompletableFuture().join();

        assertTrue(reply.echoes(command));
    }

    @Test
    void command42EchoesTheExactFenceAndCommand44IsOneWay() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        var command42 = seal(relocation, 7, NODE_A, 9);

        var command43 = runtime.applyRelocationSealCommand(command42).toCompletableFuture().join();
        runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture().join();

        assertTrue(command43.echoes(command42));
        assertEquals(NODE_B, actor.ref().nodeRid());
        runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture().join();
        assertEquals(NODE_B, actor.ref().nodeRid(), "duplicate one-way command 44 is idempotent");
    }

    @Test
    void closedSealRecordIgnoresTheSameCommand42WithoutReplyOrReseal() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        var command42 = seal(relocation, 7, NODE_A, 9);
        var first = runtime.applyRelocationSealCommand(command42).toCompletableFuture().join();
        assertTrue(first.echoes(command42));
        assertTrue(
                runtime.applyRelocationSealCommand(command42)
                        .toCompletableFuture()
                        .join()
                        .echoes(command42),
                "an open sealed record answers the same command 42 again");

        runtime.applyRelocationRouteCommand(abort(relocation)).toCompletableFuture().join();

        assertNull(
                runtime.applyRelocationSealCommand(command42).toCompletableFuture().join(),
                "Session-Actor binding §8.3: a closed record is not answered");
        relay(runtime, actor, "after-closed-duplicate").toCompletableFuture().join();
        assertEquals(
                "actor-1:after-closed-duplicate",
                stream.relays.getLast(),
                "the closed relocation's seal is not installed again");
    }

    @Test
    void command42ThatChangesFieldsOfTheRecordedRelocationIsAProtocolError() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();

        var changed = seal(relocation, NODE_A, 9, 4, BINDING_GENERATION + 1);
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                runtime.applyRelocationSealCommand(changed)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        runtime.applyRelocationRouteCommand(abort(relocation)).toCompletableFuture().join();
    }

    @Test
    void command42WithAnOlderOwnerLeaseThanTheCommittedRouteIsAMismatch() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var moved = relocation();
        runtime.applyRelocationSealCommand(seal(moved, 7, NODE_A, 9)).toCompletableFuture().join();
        // The committed route stores the target OwnerLeaseGeneration 5.
        runtime.applyRelocationRouteCommand(route(moved)).toCompletableFuture().join();

        var stale =
                seal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 10),
                        NODE_B,
                        10,
                        4,
                        BINDING_GENERATION);
        assertThrows(
                CompletionException.class,
                () -> runtime.applyRelocationSealCommand(stale).toCompletableFuture().join(),
                "a command 42 fenced by an older owner lease belongs to a finished relocation");
        var current =
                seal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 11),
                        NODE_B,
                        10,
                        5,
                        BINDING_GENERATION);
        assertTrue(
                runtime.applyRelocationSealCommand(current)
                        .toCompletableFuture()
                        .join()
                        .echoes(current));
    }

    @Test
    void theNextSealDeletesTheClosedRecordSoAnOldCommand42IsJudgedAgain() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var first = relocation();
        var firstSeal = seal(first, 7, NODE_A, 9);
        runtime.applyRelocationSealCommand(firstSeal).toCompletableFuture().join();
        runtime.applyRelocationRouteCommand(abort(first)).toCompletableFuture().join();
        var second = new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 12);
        runtime.applyRelocationSealCommand(seal(second, 7, NODE_A, 9)).toCompletableFuture().join();

        assertThrows(
                CompletionException.class,
                () -> runtime.applyRelocationSealCommand(firstSeal).toCompletableFuture().join(),
                "the binding now carries another relocation's seal");
        runtime.applyRelocationRouteCommand(abort(second)).toCompletableFuture().join();
    }

    @Test
    void lostSecondAckThenAbortResumesTheSameSourceAfterItsEarlierRecords() {
        FakeStream stream = new FakeStream();
        var runtime =
                runtime(stream, authoritySpotNode(Map.of(NODE_A, new ActorAuthority(3, 9, 4))));
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var move = relocation();
        var command = seal(move, 7, NODE_A, 9);
        runtime.applyRelocationSealCommand(command).toCompletableFuture().join();
        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 4), "before"));
        runtime.applyRelocationSealCommand(command).toCompletableFuture().join();
        var expiry = currentSealTerminal(runtime);
        var held = relay(runtime, actor, "resume");
        assertFalse(held.toCompletableFuture().isDone());
        runtime.applyRelocationRouteCommand(abort(move)).toCompletableFuture().join();
        expireRelocationSeal(runtime, expiry);
        held.toCompletableFuture().join();
        assertTrue(push(runtime, boundSend(NODE_A, 3, 9, 4), "resumed"));
        awaitBoundPushes(stream, 2);
        assertEquals(List.of("before", "resumed"), stream.boundPushes);
        assertEquals(0, stream.disconnectedPeers);
    }

    @Test
    void lostSecondAckThenSealExpiryCannotForwardToAReplacementSession() throws Exception {
        FakeStream stream = new FakeStream();
        var runtime = runtime(stream, Duration.ofHours(1));
        var actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var move = relocation();
        var command = seal(move, 7, NODE_A, 9);
        runtime.applyRelocationSealCommand(command).toCompletableFuture().join();
        runtime.applyRelocationSealCommand(command).toCompletableFuture().join();
        var held = relay(runtime, actor, "discarded");
        expireRelocationSeal(runtime);
        runtime.applyRelocationRouteCommand(abort(move)).toCompletableFuture().join();
        assertEquals(1, stream.disconnectedPeers);
        assertTrue(runtime.bound().isEmpty());
        assertThrows(CompletionException.class, () -> held.toCompletableFuture().join());
        assertTrue(stream.relays.isEmpty());
    }

    @Test
    void exactSourceAbortReleasesHeldIngressWithoutReply() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        CompletionStage<Void> held = relay(runtime, actor, "held");

        runtime.applyRelocationRouteCommand(abort(relocation)).toCompletableFuture().join();
        held.toCompletableFuture().join();

        assertEquals(NODE_A, actor.ref().nodeRid());
        assertEquals("actor-1:held", stream.relays.getLast());
        runtime.applyRelocationRouteCommand(abort(relocation)).toCompletableFuture().join();
    }

    @Test
    void command44CommitDoesNotRejudgeSourceAuthorityMirror() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();

        runtime.applyRelocationRouteCommand(route(relocation, 8, 10)).toCompletableFuture().join();

        assertEquals(NODE_B, actor.ref().nodeRid());
    }

    @Test
    void command44AbortUsesMatchingSealIdentityNotAuthorityMirror() {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream);
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        CompletionStage<Void> held = relay(runtime, actor, "held-authority-mismatch");

        runtime.applyRelocationRouteCommand(abort(relocation, 1)).toCompletableFuture().join();

        held.toCompletableFuture().join();
        assertEquals("actor-1:held-authority-mismatch", stream.relays.getLast());
    }

    @Test
    void sealDeadlineClosesThePhysicalSessionAndIgnoresLateRouteUpdate() throws Exception {
        FakeStream stream = new FakeStream();
        // The expiry itself is invoked directly below, so this injected value
        // keeps the test deterministic without waiting for wall-clock time.
        ZLinkSessionActorsRuntime runtime = runtime(stream, Duration.ofMinutes(1));
        ZLinkSessionActor actor =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        CompletionStage<Void> held = relay(runtime, actor, "held-after-seal");

        var sibling =
                runtime.bind(new ActorRef("actor-2", 8, MESH, NODE_B)).toCompletableFuture().join();

        // Hold physical cleanup until admission has been checked on the live binding.
        var beforeCleanupFailure = new AtomicReference<Throwable>();
        stream.beforeCleanup =
                () -> {
                    try {
                        var lateRef = new ActorRef("late-bind", 9, MESH, NODE_A);
                        for (var pending :
                                List.of(runtime.bind(lateRef), runtime.bindOrGet(sibling.ref()))) {
                            var failure =
                                    assertThrows(
                                            CompletionException.class,
                                            () ->
                                                    pending.toCompletableFuture()
                                                            .orTimeout(5, TimeUnit.SECONDS)
                                                            .join());
                            var cause =
                                    assertInstanceOf(
                                            ZLinkFrameworkException.class, failure.getCause());
                            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, cause.kind());
                        }
                        var renewed =
                                runtime.refreshActorLease(
                                        new ZLinkBackendActorRef(NODE_B, "actor-2", 8),
                                        runtime.boundBindingGeneration("actor-2").orElseThrow(),
                                        17,
                                        () -> {
                                            throw new AssertionError(
                                                    "closing Session published a sibling lease");
                                        });
                        assertTrue(renewed.toCompletableFuture().join().isEmpty());
                        for (var binding : List.of(actor, sibling)) {
                            for (var header :
                                    List.of(
                                            header("LateSend"),
                                            new ZLinkStreamHeader(
                                                    "LateRequest", Map.of(), Optional.of(1L)))) {
                                runtime.enterRelayDispatch(header);
                                try {
                                    var late =
                                            binding.relay(ZLinkMessage.empty())
                                                    .toCompletableFuture();
                                    var failure =
                                            assertThrows(
                                                    CompletionException.class,
                                                    () ->
                                                            late.orTimeout(5, TimeUnit.SECONDS)
                                                                    .join());
                                    assertInstanceOf(
                                            ZLinkSessionActorsRuntime.RelayBindingUnavailable.class,
                                            failure.getCause());
                                } finally {
                                    runtime.exitRelayDispatch();
                                }
                            }
                        }
                    } catch (Throwable failure) {
                        beforeCleanupFailure.set(failure);
                        throw failure;
                    }
                };
        expireRelocationSeal(runtime);
        if (beforeCleanupFailure.get() != null) {
            if (beforeCleanupFailure.get() instanceof Error error) throw error;
            if (beforeCleanupFailure.get() instanceof RuntimeException runtimeError) {
                throw runtimeError;
            }
            throw new AssertionError(beforeCleanupFailure.get());
        }

        assertEquals(1, stream.disconnectedPeers);
        assertEquals(2, stream.disconnectNotifications);
        stream.unbound.get(5, TimeUnit.SECONDS);
        awaitNoBindings(runtime);
        assertTrue(runtime.bound().isEmpty());
        assertThrows(CompletionException.class, () -> held.toCompletableFuture().join());
        runtime.applyRelocationRouteCommand(route(relocation)).toCompletableFuture().join();
        assertEquals(
                1,
                stream.disconnectedPeers,
                "a late command 44 cannot reactivate or close the Session twice");
    }

    @Test
    void configuredSealDeadlineArmsTheActualSessionScheduler() throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkSessionActorsRuntime runtime = runtime(stream, Duration.ofMillis(17));
        runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();

        runtime.applyRelocationSealCommand(seal(relocation(), 7, NODE_A, 9))
                .toCompletableFuture()
                .join();

        stream.peerDisconnected.get(2, TimeUnit.SECONDS);
        stream.unbound.get(5, TimeUnit.SECONDS);
        awaitNoBindings(runtime);
        assertTrue(
                runtime.bound().isEmpty(), "the configured Session seal deadline did not expire");
        assertEquals(1, stream.disconnectedPeers);
    }

    @Test
    void sealTimeoutStopsAdmissionBeforePhysicalCloseAndDeliversOneDisconnect() throws Exception {
        FakeStream stream = new FakeStream();
        var spotNode = authoritySpotNode(Map.of());
        var closeRequested = new CompletableFuture<Throwable>();
        var bindingGenerations = new AtomicLong();
        ZLinkSessionActorsRuntime runtime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        SESSION,
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofMinutes(1),
                        bindingGenerations::incrementAndGet,
                        null,
                        () -> true,
                        Map.of(MESH, spotNode),
                        closeRequested::complete);
        stream.runtime = runtime;
        ZLinkSessionActor actor1 =
                runtime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        ZLinkSessionActor actor2 =
                runtime.bind(new ActorRef("actor-2", 8, MESH, NODE_A)).toCompletableFuture().join();
        long actor1BindingGen = runtime.boundBindingGeneration("actor-1").orElseThrow();
        long actor2BindingGen = runtime.boundBindingGeneration("actor-2").orElseThrow();
        var relocation = relocation();
        runtime.applyRelocationSealCommand(seal(relocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        CompletionStage<Void> held = relay(runtime, actor1, "held-before-seal-timeout");
        var sealTerminal = currentSealTerminal(runtime);

        expireRelocationSeal(runtime, sealTerminal);

        closeRequested.get(5, TimeUnit.SECONDS);
        assertEquals(0, stream.disconnectNotifications);
        assertThrows(CompletionException.class, () -> held.toCompletableFuture().join());
        assertFalse(
                push(
                        runtime,
                        boundSend(NODE_A, 3, 9, 4, 7, actor1BindingGen),
                        "push-actor1-after-timeout"),
                "timed-out binding must not admit outbound push before physical close");
        assertFalse(
                push(
                        runtime,
                        new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        new ZLinkBackendActorRef(NODE_A, "actor-2", 8), 3, 9, 4),
                                actor2BindingGen),
                        "push-actor2-after-timeout"),
                "other bindings on the closing session must not admit outbound push");
        assertTrue(stream.boundPushes.isEmpty());
        assertThrows(
                CompletionException.class,
                () ->
                        relay(runtime, actor1, "relay-actor1-after-timeout")
                                .toCompletableFuture()
                                .join());
        assertThrows(
                CompletionException.class,
                () ->
                        relay(runtime, actor2, "relay-actor2-after-timeout")
                                .toCompletableFuture()
                                .join());
        assertThrows(
                CompletionException.class,
                () ->
                        runtime.bind(new ActorRef("actor-3", 9, MESH, NODE_A))
                                .toCompletableFuture()
                                .join());

        runtime.notifyDisconnectedAll().toCompletableFuture().join();
        assertEquals(
                2,
                stream.disconnectNotifications,
                "physical close must deliver exactly one disconnect per bound actor");
        expireRelocationSeal(runtime, sealTerminal);
        assertEquals(2, stream.disconnectNotifications);
    }

    @Test
    void otherSessionReplacesActorWhileTimedOutSessionWaitsForPhysicalClose() throws Exception {
        var index = new ZLinkStreamBindingIndex(new ZLinkStateLane());
        var bindingGenerations = new AtomicLong();
        var spotNode = authoritySpotNode(Map.of());

        FakeStream oldStream = new FakeStream();
        var oldCloseRequested = new CompletableFuture<Throwable>();
        ZLinkSessionActorsRuntime oldRuntime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        oldStream,
                        SESSION,
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofMinutes(1),
                        bindingGenerations::incrementAndGet,
                        index,
                        () -> true,
                        Map.of(MESH, spotNode),
                        oldCloseRequested::complete);
        oldStream.runtime = oldRuntime;

        FakeStream newStream = new FakeStream();
        newStream.nativeBindingGeneration = BINDING_GENERATION + 1;
        var newCloseRequested = new CompletableFuture<Throwable>();
        ZLinkSessionActorsRuntime newRuntime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        newStream,
                        RoutingId.from("session-replacement"),
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofMinutes(1),
                        bindingGenerations::incrementAndGet,
                        index,
                        () -> true,
                        Map.of(MESH, spotNode),
                        newCloseRequested::complete);
        newStream.runtime = newRuntime;

        oldRuntime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        oldRuntime.bind(new ActorRef("actor-2", 8, MESH, NODE_A)).toCompletableFuture().join();
        long oldGen = oldRuntime.boundBindingGeneration("actor-1").orElseThrow();
        long actor2Gen = oldRuntime.boundBindingGeneration("actor-2").orElseThrow();
        oldRuntime
                .applyRelocationSealCommand(seal(relocation(), 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        var sealTerminal = currentSealTerminal(oldRuntime);

        // Expire old Session's seal while holding its physical close.
        expireRelocationSeal(oldRuntime, sealTerminal);
        oldCloseRequested.get(5, TimeUnit.SECONDS);
        assertEquals(0, oldStream.disconnectNotifications);

        // Closing Session itself still rejects new binds.
        assertThrows(
                CompletionException.class,
                () ->
                        oldRuntime
                                .bind(new ActorRef("actor-3", 9, MESH, NODE_A))
                                .toCompletableFuture()
                                .join());

        // Another Session binds the same Actor immediately (§13) without waiting for old close.
        newRuntime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        long newGen = newRuntime.boundBindingGeneration("actor-1").orElseThrow();
        assertTrue(newGen > oldGen);

        // Outbound push goes only to the new Session; old generation and closing actor-2 are
        // rejected.
        assertFalse(push(oldRuntime, boundSend(NODE_A, 3, 9, 4, 7, oldGen), "push-old"));
        assertFalse(
                push(
                        oldRuntime,
                        new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        new ZLinkBackendActorRef(NODE_A, "actor-2", 8), 3, 9, 4),
                                actor2Gen),
                        "push-actor2-closing"));
        assertTrue(push(newRuntime, boundSend(NODE_A, 3, 9, 4, 7, newGen), "push-new"));
        assertTrue(oldStream.boundPushes.isEmpty());
        assertEquals(1, newStream.boundPushes.size());

        // Releasing old Session's physical close notifies only actor-2 once and leaves
        // the new Session's actor-1 binding intact.
        oldRuntime.notifyDisconnectedAll().toCompletableFuture().join();
        assertEquals(List.of("actor-2"), oldStream.disconnectActorIds);
        assertEquals(1, oldStream.disconnectNotifications);
        assertTrue(push(newRuntime, boundSend(NODE_A, 3, 9, 4, 7, newGen), "push-after-old-close"));
        assertEquals(2, newStream.boundPushes.size());
        assertFalse(newCloseRequested.isDone());
    }

    @Test
    void staleSealTimeoutAndOldSessionRetirementDoNotAffectNewSessionBinding() throws Exception {
        FakeStream stream = new FakeStream();
        var spotNode = authoritySpotNode(Map.of());
        var bindingGenerations = new AtomicLong();
        var oldCloseRequested = new CompletableFuture<Throwable>();
        ZLinkSessionActorsRuntime oldRuntime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        SESSION,
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofMinutes(1),
                        bindingGenerations::incrementAndGet,
                        null,
                        () -> true,
                        Map.of(MESH, spotNode),
                        oldCloseRequested::complete);
        RoutingId newSession = RoutingId.from("session-2");
        var newCloseRequested = new CompletableFuture<Throwable>();
        ZLinkSessionActorsRuntime newRuntime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        newSession,
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        Duration.ofMinutes(1),
                        bindingGenerations::incrementAndGet,
                        null,
                        () -> true,
                        Map.of(MESH, spotNode),
                        newCloseRequested::complete);
        stream.runtime = oldRuntime;
        oldRuntime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        var oldRelocation = relocation();
        oldRuntime
                .applyRelocationSealCommand(seal(oldRelocation, 7, NODE_A, 9))
                .toCompletableFuture()
                .join();
        var oldSealTerminal = currentSealTerminal(oldRuntime);

        stream.runtime = newRuntime;
        newRuntime.bind(new ActorRef("actor-1", 7, MESH, NODE_A)).toCompletableFuture().join();
        long newBindingGen = newRuntime.boundBindingGeneration("actor-1").orElseThrow();

        expireRelocationSeal(oldRuntime, oldSealTerminal);
        oldCloseRequested.get(5, TimeUnit.SECONDS);
        oldRuntime.notifyDisconnectedAll().toCompletableFuture().join();

        var newPush = boundSend(NODE_A, 3, 9, 4, 7, newBindingGen);
        assertTrue(
                push(newRuntime, newPush, "push-new-session"),
                "old session seal timeout and retirement must not affect new session binding");
        assertEquals(List.of("push-new-session"), stream.boundPushes);

        var firstSeal =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 21),
                        new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                "coordinator", 2, NODE_A, 3, "store-v4"),
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(NODE_A, "actor-1", 7), 3, 9, 4),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                NODE_A, 3, "session-owner", 4, newSession, newBindingGen),
                        NODE_B,
                        4);
        newRuntime.applyRelocationSealCommand(firstSeal).toCompletableFuture().join();
        var staleNewSeal = currentSealTerminal(newRuntime);
        newRuntime
                .applyRelocationRouteCommand(
                        new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                                firstSeal.relocation(),
                                firstSeal.coordinator(),
                                firstSeal.senderRole(),
                                new ZLinkServiceM6BWireCodec.ActorIdentity("actor-1", 7),
                                firstSeal.session(),
                                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT,
                                0,
                                9,
                                null,
                                0,
                                0))
                .toCompletableFuture()
                .join();

        expireRelocationSeal(newRuntime, staleNewSeal);
        assertFalse(newCloseRequested.isDone(), "stale seal timeout must not close new session");
        assertTrue(
                push(newRuntime, newPush, "push-after-stale-seal"),
                "stale seal timeout must not stop admission on active binding");
        newRuntime.notifyDisconnectedAll().toCompletableFuture().join();
    }

    private static void expireRelocationSeal(ZLinkSessionActorsRuntime runtime) {
        expireRelocationSeal(runtime, currentSealTerminal(runtime));
    }

    private static ZLinkSessionActorsRuntime.SealTerminal currentSealTerminal(
            ZLinkSessionActorsRuntime runtime) {
        return runtime.sealTerminals.values().iterator().next();
    }

    private static void expireRelocationSeal(
            ZLinkSessionActorsRuntime runtime, ZLinkSessionActorsRuntime.SealTerminal terminal) {
        runtime.expireRelocationSeal(terminal);
    }

    private static ZLinkServiceM6BWireCodec.RelocationIdentity relocation() {
        return new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 9);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationSeal seal(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation,
            long actorGeneration,
            RoutingId actorNodeRid,
            long authorityOwnerGeneration) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                relocation,
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "coordinator", 2, NODE_A, 3, "store-v4"),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new ZLinkBackendActorRef(actorNodeRid, "actor-1", actorGeneration),
                        3,
                        authorityOwnerGeneration,
                        4),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        NODE_A, 3, "session-owner", 4, SESSION, BINDING_GENERATION),
                RoutingId.from("relocation-target"),
                7);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationSeal seal(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation,
            RoutingId actorNodeRid,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long bindingGeneration) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                relocation,
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "coordinator", 2, actorNodeRid, 3, "store-v4"),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new ZLinkBackendActorRef(actorNodeRid, "actor-1", 7),
                        3,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        NODE_A, 3, "session-owner", 4, SESSION, bindingGeneration),
                RoutingId.from("relocation-target"),
                7);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute route(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation) {
        return route(relocation, 9, 10);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute route(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation,
            long previousAuthorityOwnerGeneration,
            long currentAuthorityOwnerGeneration) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                relocation,
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "coordinator", 2, NODE_A, 3, "store-v4"),
                ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                new ZLinkServiceM6BWireCodec.ActorIdentity("actor-1", 7),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        NODE_A, 3, "session-owner", 4, SESSION, BINDING_GENERATION),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                previousAuthorityOwnerGeneration,
                currentAuthorityOwnerGeneration,
                NODE_B,
                4,
                5);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute abort(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation) {
        return abort(relocation, 9);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute abort(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation,
            long currentAuthorityOwnerGeneration) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                relocation,
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "coordinator", 2, NODE_A, 3, "store-v4"),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorIdentity("actor-1", 7),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        NODE_A, 3, "session-owner", 4, SESSION, BINDING_GENERATION),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT,
                0,
                currentAuthorityOwnerGeneration,
                null,
                0,
                0);
    }

    private static CompletionStage<Void> relay(
            ZLinkSessionActorsRuntime runtime, ZLinkSessionActor actor, String packetName) {
        runtime.enterRelayDispatch(header(packetName));
        try {
            return actor.relay(ZLinkMessage.empty());
        } finally {
            runtime.exitRelayDispatch();
        }
    }

    static ZLinkSessionActorsRuntime runtime(FakeStream stream) {
        return runtime(stream, authoritySpotNode(Map.of()));
    }

    private static ZLinkSessionActorsRuntime runtime(
            FakeStream stream, ZLinkInternalSpotNode spotNode) {
        var owner = new java.util.concurrent.atomic.AtomicReference<ZLinkSessionActorsRuntime>();
        ZLinkSessionActorsRuntime runtime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        SESSION,
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        new ZLinkLocationOptions().sessionRelocationSealTimeout(),
                        new AtomicLong()::incrementAndGet,
                        null,
                        () -> true,
                        Map.of(MESH, spotNode),
                        failure -> {
                            stream.disconnectPeer(SESSION);
                            owner.get().notifyDisconnectedAll().toCompletableFuture().join();
                        });
        owner.set(runtime);
        stream.runtime = runtime;
        return runtime;
    }

    private static void corruptIngressGateProjection(
            ZLinkSessionActorsRuntime runtime, long objectGeneration, long bindingGeneration) {
        runtime.ingressGates.put(
                "actor-1",
                new ZLinkSessionActorsRuntime.IngressGate(objectGeneration, bindingGeneration));
    }

    private static ZLinkSessionActorsRuntime runtime(
            FakeStream stream, Duration sessionRelocationSealTimeout) {
        ZLinkInternalSpotNode spotNode = authoritySpotNode(Map.of());
        var owner = new java.util.concurrent.atomic.AtomicReference<ZLinkSessionActorsRuntime>();
        ZLinkSessionActorsRuntime runtime =
                new ZLinkSessionActorsRuntime(
                        spotNode,
                        stream,
                        SESSION,
                        null,
                        new RawSerializer(),
                        null,
                        true,
                        ZLinkStreamCodec.RAW,
                        null,
                        sessionRelocationSealTimeout,
                        new AtomicLong()::incrementAndGet,
                        null,
                        () -> true,
                        Map.of(MESH, spotNode),
                        failure -> {
                            stream.beforeCleanup.run();
                            stream.disconnectPeer(SESSION);
                            owner.get().notifyDisconnectedAll().toCompletableFuture().join();
                            stream.sessionCleanup.complete(null);
                        });
        owner.set(runtime);
        stream.runtime = runtime;
        return runtime;
    }

    private static ZLinkServiceM6BWireCodec.BoundSessionSend boundSend(
            RoutingId nodeRid,
            long nodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        return boundSend(
                nodeRid,
                nodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                7,
                BINDING_GENERATION);
    }

    private static ZLinkServiceM6BWireCodec.BoundSessionSend boundSend(
            RoutingId nodeRid,
            long nodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long objectGeneration,
            long bindingGeneration) {
        return new ZLinkServiceM6BWireCodec.BoundSessionSend(
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new ZLinkBackendActorRef(nodeRid, "actor-1", objectGeneration),
                        nodeGeneration,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration),
                bindingGeneration);
    }

    private static boolean push(
            ZLinkSessionActorsRuntime runtime,
            ZLinkServiceM6BWireCodec.BoundSessionSend command,
            String payload) {
        return runtime.acceptBoundSessionSendAsync(command, outboundPayload(payload))
                .toCompletableFuture()
                .join();
    }

    private static systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                    .ApplicationPayload
            outboundPayload(String value) {
        try (Message message = Message.from(value.getBytes(StandardCharsets.UTF_8))) {
            return systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                    .encodeFrameworkMultipart(List.of(message));
        }
    }

    private static ZLinkInternalSpotNode authoritySpotNode(
            Map<RoutingId, ActorAuthority> authorities) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkSessionActorBindingContractTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "boundSessionRoute" -> Optional.empty();
                                    case "routingId" -> NODE_A;
                                    case "localNodeGeneration" -> 3L;
                                    case "localAuthorityLeaseGeneration" -> 4L;
                                    case "actorNodeGeneration" ->
                                            authorities
                                                    .get(
                                                            ((ZLinkBackendActorRef) arguments[0])
                                                                    .nodeRid())
                                                    .nodeGeneration();
                                    case "actorAuthorityOwnerGeneration" ->
                                            authorities
                                                    .get(
                                                            ((ZLinkBackendActorRef) arguments[0])
                                                                    .nodeRid())
                                                    .authorityOwnerGeneration();
                                    case "actorAuthorityOwnerLeaseGeneration" ->
                                            authorities
                                                    .get(
                                                            ((ZLinkBackendActorRef) arguments[0])
                                                                    .nodeRid())
                                                    .ownerLeaseGeneration();
                                    case "observeActorAuthority" -> null;
                                    case "rememberActorAuthority" ->
                                            throw new AssertionError(
                                                    "route commit must not overwrite the live"
                                                            + " target lease");
                                    case "name" -> "authority-spot";
                                    case "close" -> null;
                                    case "toString" -> "authority-spot";
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private record ActorAuthority(
            long nodeGeneration, long authorityOwnerGeneration, long ownerLeaseGeneration) {}

    private static ZLinkStreamHeader header(String name) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.SEND,
                ZLinkStreamCodec.RAW,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                Optional.empty(),
                name,
                Map.of());
    }

    private static final class RawSerializer implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from(String.valueOf(value).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new UnsupportedOperationException();
        }
    }

    //  The two unbind submits are dispatched as independent pool tasks, so
    //  they arrive in an arbitrary order and only their set is deterministic.
    private static void awaitUnbinds(FakeStream stream, String... expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (stream.unbinds.size() < expected.length) {
            if (System.nanoTime() > deadline) {
                assertEquals(
                        Set.of(expected),
                        Set.copyOf(stream.unbinds),
                        "unbind submissions did not arrive");
                return;
            }
            Thread.onSpinWait();
        }
    }

    private static void awaitBoundPushes(FakeStream stream, int expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (stream.boundPushes.size() < expected) {
            if (System.nanoTime() > deadline) {
                assertEquals(
                        expected, stream.boundPushes.size(), "bound Session FIFO did not drain");
                return;
            }
            Thread.onSpinWait();
        }
    }

    private static void awaitBoundPushAdmissions(FakeStream stream, int expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (stream.boundPushAdmissions.size() < expected) {
            if (System.nanoTime() > deadline) {
                assertEquals(
                        expected,
                        stream.boundPushAdmissions.size(),
                        "bound Session physical admission did not start");
                return;
            }
            Thread.onSpinWait();
        }
    }

    private static boolean await(CountDownLatch latch) {
        try {
            return latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    static final class FakeStream implements ZLinkBackendStreamSocket {
        private CompletableFuture<Duration> bindSubmitted = new CompletableFuture<>();
        private Runnable onPublication;
        private long nativeBindingGeneration = BINDING_GENERATION;
        private boolean prepared;
        private final CompletableFuture<Void> registered = new CompletableFuture<>();
        private final CompletableFuture<Void> unbound = new CompletableFuture<>();
        private boolean holdUnboundControl;
        private final CompletableFuture<Void> unboundControlSubmitted = new CompletableFuture<>();
        private final CompletableFuture<Void> unboundControlDelivery = new CompletableFuture<>();
        private String disconnectPacketName;
        private ZLinkStreamCodec disconnectCodec;
        private byte[] disconnectReply =
                ZLinkStreamFrameCodec.encode(
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.RESPONSE,
                                ZLinkStreamCodec.RAW,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.of(1L),
                                "",
                                Map.of()),
                        new byte[0]);
        private byte[] disconnectBody;
        private final List<String> binds = new ArrayList<>();
        private final List<String> bindingEvents = new ArrayList<>();
        private final List<ControlFrame> controls =
                java.util.Collections.synchronizedList(new ArrayList<>());
        //  `unbindActor` is submitted from a pool thread (ZLinkBoundActor
        //  hops off the completing thread on purpose), so the recording list
        //  is read by the test thread while a pool thread appends to it.
        private final List<String> unbinds = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<String> relays = new ArrayList<>();
        private final List<Long> relaySequences =
                java.util.Collections.synchronizedList(new ArrayList<>());
        private final List<ZLinkStreamHeader> relayHeaders =
                java.util.Collections.synchronizedList(new ArrayList<>());
        private final Map<String, CompletableFuture<Void>> pendingUnbinds =
                new ConcurrentHashMap<>();
        private RuntimeException boundAdmissionFailure;
        private CompletableFuture<Void> boundAdmission;
        private final CompletableFuture<Void> admissionStarted = new CompletableFuture<>();
        private boolean deferUnbind;
        private List<Integer> lastUnreliablePush;
        private SubmitResult relayFailure;
        private CompletableFuture<List<Message>> pendingBoundRequest;
        CompletionStage<Void> bindingAcknowledgement = CompletableFuture.completedFuture(null);
        private CompletableFuture<List<Message>> pendingDisconnectNotification;
        private final CompletableFuture<Void> disconnectNotificationSubmitted =
                new CompletableFuture<>();
        private CountDownLatch blockRelayEntered;
        private CountDownLatch blockRelayRelease;
        private final List<RoutingId> preparedNodes =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private Runnable relocationEntered;
        private CompletionStage<Void> relocationPreparation;
        private volatile boolean boundPushAvailable = true;
        private final List<String> boundPushes = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<CompletableFuture<Void>> boundPushAdmissions =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private boolean deferBoundPushAdmission;
        private boolean controlAvailable = true;
        private boolean observeCommand36DuringBoundAdmission;
        private final Set<String> nativePublished = ConcurrentHashMap.newKeySet();
        private CompletableFuture<Command36Observation> command36Observation;
        private final List<String> otherEvents = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<String> disconnectActorIds =
                java.util.Collections.synchronizedList(new ArrayList<>());
        private int disconnectNotifications;
        private RuntimeException disconnectSubmissionFailure;
        private RuntimeException unbindFailure;
        private final CompletableFuture<Void> sessionCleanup = new CompletableFuture<>();
        private int disconnectedPeers;
        private Runnable beforeCleanup = () -> {};
        private final CompletableFuture<Void> peerDisconnected = new CompletableFuture<>();
        private long nextIngressSequence = 1;
        private boolean closed;
        private ZLinkSessionActorsRuntime runtime;

        @Override
        public String name() {
            return "session-contract";
        }

        @Override
        public void close() {
            closed = true;
        }

        @Override
        public void bind(String endpoint) {}

        @Override
        public void setTlsServer(
                String certificatePath, String keyPath, boolean requireClientCertificate) {}

        @Override
        public void setLinger(java.time.Duration linger) {}

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public void disconnectPeer(RoutingId routingId) {
            disconnectedPeers++;
            peerDisconnected.complete(null);
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public ZLinkBackendStreamReceived recv() {
            return null;
        }

        @Override
        public void onTransportError(ZLinkBackendStreamErrorHandler handler) {}

        @Override
        public void startSessionService() {}

        @Override
        public long boundActorBindingGeneration(RoutingId sessionRid, String actorId) {
            if (prepared && nativeBindingGeneration > 0) registered.complete(null);
            return nativeBindingGeneration;
        }

        @Override
        public long allocateBoundSessionIngressSequence() {
            return nextIngressSequence++;
        }

        @Override
        public boolean send(RoutingId routingId, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public boolean send(
                RoutingId routingId, String packetName, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public CompletionStage<Void> admitActorBound(
                RoutingId rid,
                ZLinkStreamHeader bound,
                Message boundPayload,
                ZLinkStreamHeader generation,
                Message generationPayload) {
            if (boundAdmissionFailure != null) throw boundAdmissionFailure;
            if (boundAdmission != null) {
                admissionStarted.complete(null);
                return boundAdmission;
            }
            return ZLinkBackendStreamSocket.super.admitActorBound(
                    rid, bound, boundPayload, generation, generationPayload);
        }

        @Override
        public CompletionStage<Void> sendAsync(
                RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
            CompletionStage<Void> admission =
                    ZLinkBackendStreamSocket.super.sendAsync(routingId, header, parts);
            if (holdUnboundControl && header.packetName().equals("$zlink.actor.unbound")) {
                unboundControlSubmitted.complete(null);
                return unboundControlDelivery;
            }
            if (observeCommand36DuringBoundAdmission
                    && header.packetName().equals("$zlink.actor.bound")) {
                var payload = outboundPayload("queued-command-36");
                CompletionStage<Boolean> queuedCommand =
                        CompletableFuture.supplyAsync(
                                        () ->
                                                runtime.acceptBoundSessionSendAsync(
                                                        boundSend(NODE_A, 3, 9, 4), payload))
                                .join();
                command36Observation =
                        queuedCommand
                                .thenApply(
                                        accepted ->
                                                new Command36Observation(
                                                        accepted,
                                                        nativePublished.contains("actor-1")))
                                .toCompletableFuture();
                if (ZLinkStateLane.current() == null) {
                    command36Observation.join();
                }
            }
            return admission;
        }

        @Override
        public boolean send(
                RoutingId routingId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            if (header.kind() == ZLinkStreamMessageKind.CONTROL) {
                int slot =
                        Short.toUnsignedInt(
                                ByteBuffer.wrap(parts.getFirst().toByteArray(), 1, Short.BYTES)
                                        .getShort());
                runtime.findBySlot(slot)
                        .ifPresentOrElse(
                                actor -> bindingEvents.add("framework-visible:" + actor.actorId()),
                                () -> bindingEvents.add("framework-missing:" + slot));
                controls.add(new ControlFrame(header.packetName(), parts.getFirst().toByteArray()));
                bindingEvents.add("control:" + header.packetName());
                return controlAvailable;
            }
            return true;
        }

        List<String> controlNames() {
            synchronized (controls) {
                return controls.stream().map(ControlFrame::name).toList();
            }
        }

        int controlSlot(int index) {
            byte[] payload = controls.get(index).payload();
            return Short.toUnsignedInt(ByteBuffer.wrap(payload, 1, Short.BYTES).getShort());
        }

        @Override
        public boolean reply(
                RoutingId routingId,
                long requestSeq,
                String packetName,
                List<Message> parts,
                SendFlags flags) {
            return true;
        }

        @Override
        public boolean reply(
                RoutingId routingId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            return true;
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                int actorSlot,
                int udpGeneration) {
            return bindActor(sessionRid, actor);
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid, ZLinkBackendActorRef actor) {
            binds.add(actor.actorId());
            bindingEvents.add("prepare:" + actor.actorId());
            if (prepared) {
                return new ZLinkBackendActorBindOperation.Prepared() {
                    @Override
                    public long generation() {
                        return BINDING_GENERATION;
                    }

                    @Override
                    public CompletionStage<Void> submit(
                            Duration timeout,
                            Runnable validate,
                            Consumer<CompletionStage<?>> trackPending) {
                        trackPending.accept(bindingAcknowledgement);
                        bindSubmitted.complete(timeout);
                        return bindingAcknowledgement.thenRun(
                                () -> {
                                    validate.run();
                                    nativeBindingGeneration = generation();
                                });
                    }
                };
            }
            return timeout -> {
                var acknowledgement = bindingAcknowledgement;
                bindSubmitted.complete(timeout);
                return acknowledgement;
            };
        }

        @Override
        public void publishBoundActor(RoutingId sessionRid, String actorId) {
            if (runtime.bound().stream().anyMatch(actor -> actor.actorId().equals(actorId))) {
                bindingEvents.add("publish-visible:" + actorId);
            } else {
                bindingEvents.add("publish-missing:" + actorId);
            }
            bindingEvents.add("publish:" + actorId);
            nativePublished.add(actorId);
            if (onPublication != null) onPublication.run();
        }

        @Override
        public CompletionStage<Void> releaseDisconnectedActor(
                RoutingId sessionRid, String actorId, long generation, Duration timeout) {
            return unbindActor(sessionRid, actorId).submit(timeout);
        }

        @Override
        public ZLinkBackendActorUnbindOperation unbindActor(RoutingId sessionRid, String actorId) {
            return timeout -> {
                if (deferUnbind) {
                    CompletableFuture<Void> pending = new CompletableFuture<>();
                    //  Publish the deferred future before the recording entry:
                    //  the test waits on `unbinds` and then resolves the
                    //  matching pending future.
                    pendingUnbinds.put(actorId, pending);
                    unbinds.add(actorId);
                    return pending;
                }
                unbinds.add(actorId);
                unbound.complete(null);
                if (unbindFailure != null) {
                    return CompletableFuture.failedFuture(unbindFailure);
                }
                return CompletableFuture.completedFuture(null);
            };
        }

        @Override
        public CompletionStage<Void> relocateBoundActor(
                RoutingId sessionRid,
                String actorId,
                long bindingGeneration,
                ZLinkBackendActorRef targetActor,
                ZLinkInternalSpotNode targetSpotNode,
                Duration timeout) {
            if (actorId.equals("actor-2")) {
                return CompletableFuture.failedFuture(new IllegalStateException("route failed"));
            }
            preparedNodes.add(targetActor.nodeRid());
            if (relocationEntered != null) {
                relocationEntered.run();
            }
            if (relocationPreparation != null && preparedNodes.size() == 1) {
                return relocationPreparation;
            }
            return ZLinkBackendStreamSocket.super.relocateBoundActor(
                    sessionRid, actorId, bindingGeneration, targetActor, targetSpotNode, timeout);
        }

        @Override
        public boolean sendBoundActor(
                RoutingId sessionRid, String actorId, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public boolean sendBoundSessionPush(
                RoutingId sessionRid, List<Message> parts, SendFlags flags) {
            if (!boundPushAvailable) {
                return false;
            }
            boundPushes.add(new String(parts.getFirst().toByteArray(), StandardCharsets.UTF_8));
            return true;
        }

        @Override
        public CompletionStage<Void> sendBoundSessionPushAsync(
                RoutingId sessionRid, List<Message> parts) {
            if (!deferBoundPushAdmission) {
                return ZLinkBackendStreamSocket.super.sendBoundSessionPushAsync(sessionRid, parts);
            }
            boundPushes.add(new String(parts.getFirst().toByteArray(), StandardCharsets.UTF_8));
            CompletableFuture<Void> admission = new CompletableFuture<>();
            boundPushAdmissions.add(admission);
            return admission;
        }

        @Override
        public CompletionStage<Void> sendBoundSessionPushAsync(
                RoutingId sessionRid, int slot, List<Message> parts, int channel, int generation) {
            if (channel < 0) {
                return ZLinkBackendStreamSocket.super.sendBoundSessionPushAsync(
                        sessionRid, slot, parts, channel, generation);
            }
            lastUnreliablePush = List.of(slot, channel, generation);
            boundPushes.add(parts.getFirst().toUtf8String());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean relayBoundActor(
                RoutingId sessionRid,
                String actorId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            relays.add(actorId + ":" + header.packetName());
            if (actorId.equals("actor-1") && header.packetName().equals("held-other")) {
                otherEvents.add(
                        runtime.find(actorId).orElseThrow().ref().nodeRid()
                                + ":"
                                + header.packetName());
            }
            relayHeaders.add(header);
            if (blockRelayEntered != null) {
                blockRelayEntered.countDown();
                CountDownLatch release = blockRelayRelease;
                blockRelayEntered = null;
                if (!await(release)) {
                    throw new AssertionError("blocked relay was not released");
                }
            }
            if (relayFailure != null) {
                throw new ZlinkSubmitException(relayFailure);
            }
            return true;
        }

        @Override
        public boolean relayBoundActor(
                RoutingId sessionRid,
                String actorId,
                long sourceSessionSequence,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            relaySequences.add(sourceSessionSequence);
            return relayBoundActor(sessionRid, actorId, header, parts, flags);
        }

        @Override
        public CompletionStage<List<Message>> requestBoundActor(
                RoutingId sessionRid,
                String actorId,
                long sourceSessionSequence,
                ZLinkStreamHeader header,
                List<Message> parts,
                Duration timeout) {
            relaySequences.add(sourceSessionSequence);
            if ("MixedRelay".equals(header.packetName())) {
                return CompletableFuture.completedFuture(
                        List.of(
                                Message.from(
                                        ZLinkStreamFrameCodec.encode(
                                                ZLinkStreamHeader.createResponse(
                                                        header,
                                                        ZLinkStreamCodec.RAW,
                                                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                                        "",
                                                        Map.of()),
                                                new byte[0]))));
            }
            return requestBoundActor(sessionRid, actorId, header, parts, timeout);
        }

        @Override
        public CompletionStage<List<Message>> requestBoundActor(
                RoutingId sessionRid,
                String actorId,
                ZLinkStreamHeader header,
                List<Message> parts,
                Duration timeout) {
            if (actorId.equals("actor-1") && header.packetName().equals("held-other")) {
                otherEvents.add(
                        runtime.find(actorId).orElseThrow().ref().nodeRid()
                                + ":"
                                + header.packetName());
            }
            relayHeaders.add(header);
            if (ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME.equals(
                    header.packetName())) {
                disconnectActorIds.add(actorId);
                disconnectNotifications++;
                disconnectNotificationSubmitted.complete(null);
                if (pendingDisconnectNotification != null) {
                    CompletableFuture<List<Message>> pending = pendingDisconnectNotification;
                    pendingDisconnectNotification = null;
                    return pending;
                }
            } else if (pendingBoundRequest != null) {
                return pendingBoundRequest;
            }
            return CompletableFuture.completedFuture(List.of(Message.from(new byte[0])));
        }

        @Override
        public CompletionStage<List<Message>> requestExactActor(
                ZLinkBackendActorRef actor,
                ZLinkStreamHeader header,
                List<Message> parts,
                Duration timeout) {
            if (ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME.equals(
                    header.packetName())) {
                if (actor.actorId().equals("actor-1"))
                    otherEvents.add(actor.nodeRid() + ":" + header.packetName());
                disconnectPacketName = header.packetName();
                disconnectCodec = header.codec();
                disconnectBody = parts.getFirst().toByteArray();
                disconnectActorIds.add(actor.actorId());
                disconnectNotifications++;
                disconnectNotificationSubmitted.complete(null);
                if (disconnectSubmissionFailure != null) {
                    RuntimeException failure = disconnectSubmissionFailure;
                    disconnectSubmissionFailure = null;
                    throw failure;
                }
                if (pendingDisconnectNotification != null) {
                    CompletableFuture<List<Message>> pending = pendingDisconnectNotification;
                    pendingDisconnectNotification = null;
                    return pending;
                }
            }
            return CompletableFuture.completedFuture(List.of(Message.from(disconnectReply)));
        }
    }

    private record Command36Observation(boolean accepted, boolean nativePublished) {}

    private record ControlFrame(String name, byte[] payload) {}
}
