package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture.decode;
import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocolTest.opaqueJournal;
import static systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireTargetFixture.*;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.binding.ZLinkRelocationRawSessionFixture;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testutil.PerCallAllocation;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Supplier;

final class ZLinkUserSpotRetireTargetEndpointTest {
    private static final ZLinkStoreCancellation OPEN = () -> false;

    @Test
    void failedActorReplyEncodingReleasesTheBindingSubmissionPlace() {
        var owner = RoutingId.from("reply-owner");
        var session = RoutingId.from("reply-session");
        var source = RoutingId.from("reply-source");
        var actorId = "actor-a";
        var binding = new ZLinkBindingSubmissions.Binding(owner, session, 3);
        var submissions = new ZLinkBindingSubmissions();
        var peer =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, args) ->
                                        method.getName().equals("reserveSessionReply")
                                                ? submissions.reserveRelay(binding)
                                                : null);
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(UUID.randomUUID(), 1),
                        source,
                        1,
                        "source-owner",
                        1,
                        owner,
                        1,
                        "target-owner",
                        1,
                        "mesh",
                        "room",
                        "room",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.placeholder(),
                        List.of(
                                new ZLinkSpotRetireControl.ParticipantFence(
                                        "actor:actor-a", 1, actorId, "actor", false, 1, 1)),
                        List.of(
                                new ZLinkSpotRetireControl.SessionRouteFence(
                                        actorId,
                                        1,
                                        1,
                                        "store-version",
                                        owner,
                                        1,
                                        "owner",
                                        1,
                                        session,
                                        3)));
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        owner,
                        1,
                        new ZLinkAggregateRelocationCoordinator(
                                new AuthorityState().proxy(), ignored -> true),
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        ignored -> TestSpot.class,
                        null,
                        null,
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> CompletableFuture.completedFuture(null),
                        null,
                        ZLinkSpotRetireControl.client(peer),
                        null,
                        null);
        var relay =
                endpoint.productionReplyRelay(
                        request,
                        ZLinkSpotRuntimeTestAccess.noAcceptedRelocationRequests(
                                request, Runnable::run));
        var record =
                new ZLinkActorAcceptedJournal.Record(
                        actorId,
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.SEND,
                                ZLinkStreamCodec.RAW,
                                null,
                                Optional.empty(),
                                "reply",
                                Map.of(),
                                Optional.empty()),
                        new byte[0],
                        source,
                        1,
                        "source-owner",
                        1,
                        session,
                        3,
                        1,
                        1,
                        1,
                        Optional.of(7L),
                        1,
                        0);

        var reservation = relay.reserveActorReply(record);
        try {
            relay.completeActor(record, 1, Optional.of(new byte[0]), null, reservation);
        } catch (RuntimeException expectedEncodingFailure) {
            // The next submission verifies that a failed frame did not retain this place.
        }

        var next = submissions.submit(binding, () -> CompletableFuture.completedFuture(null));
        assertTrue(next.toCompletableFuture().isDone());
        next.toCompletableFuture().join();

        var emptyReservation = relay.reserveActorReply(record);
        var emptyReply = relay.completeActor(record, 2, Optional.empty(), null, emptyReservation);
        assertThrows(CompletionException.class, () -> emptyReply.toCompletableFuture().join());
        var afterEmpty = submissions.submit(binding, () -> CompletableFuture.completedFuture(null));
        assertTrue(afterEmpty.toCompletableFuture().isDone());
        afterEmpty.toCompletableFuture().join();
    }

    @Test
    void replayDiagnosticsOffDoesNotAllocatePacketNamesOrFailureReports() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addRouteMesh("mesh");

        var registration = options.registration();
        registration.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.OFF);
        try (var runtime =
                new ZLinkSpotRuntime(
                        (ZLinkBackendAdapterProvider)
                                Proxy.newProxyInstance(
                                        getClass().getClassLoader(),
                                        new Class<?>[] {ZLinkBackendAdapterProvider.class},
                                        (proxy, method, args) -> null),
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        registration,
                        null,
                        (ZLinkBackendContext)
                                Proxy.newProxyInstance(
                                        getClass().getClassLoader(),
                                        new Class<?>[] {ZLinkBackendContext.class},
                                        (proxy, method, args) -> null),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        Map.of(
                                "mesh",
                                (ZLinkInternalMeshNode)
                                        Proxy.newProxyInstance(
                                                getClass().getClassLoader(),
                                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                                (proxy, method, args) -> null)))) {
            var node = RoutingId.from("replay-node");
            var request =
                    new ZLinkSpotRetireControl.StageRequest(
                            new ZLinkSpotRetireControl.Fence(UUID.randomUUID(), 1),
                            node,
                            1,
                            "source",
                            1,
                            node,
                            1,
                            "target",
                            1,
                            "mesh",
                            "room",
                            "room",
                            false,
                            false,
                            ZLinkRelocationStreamFixture.placeholder(),
                            List.of(
                                    new ZLinkSpotRetireControl.ParticipantFence(
                                            "spot:room", 2, "room", "room", false, 1, 1)));
            var peer =
                    (ZLinkInternalMeshNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalMeshNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalMeshNode.class},
                                    (proxy, method, args) -> {
                                        throw new AssertionError(method.getName());
                                    });
            var endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            node,
                            1,
                            new ZLinkAggregateRelocationCoordinator(
                                    new AuthorityState().proxy(), ignored -> true),
                            new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                            ignored -> TestSpot.class,
                            null,
                            null,
                            Duration.ofSeconds(1),
                            (ignored, cancellation) -> CompletableFuture.completedFuture(null),
                            runtime,
                            ZLinkSpotRetireControl.client(peer),
                            null,
                            null);
            var relay =
                    endpoint.productionReplyRelay(
                            request,
                            ZLinkSpotRuntimeTestAccess.noAcceptedRelocationRequests(
                                    request, Runnable::run));
            byte[] packetName = new byte[8192];
            java.util.Arrays.fill(packetName, (byte) 'a');
            var record =
                    new ZLinkSpotAcceptedJournal.Record(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(node),
                            Optional.of("room"),
                            Optional.empty(),
                            MetadataFrame.getDefaultInstance(),
                            List.of(packetName),
                            1,
                            2,
                            "source",
                            1,
                            1,
                            1,
                            null);
            var failure = new IllegalStateException("replay failed");
            Runnable success =
                    () ->
                            relay.completeSpot(record, 1, List.of(), null)
                                    .toCompletableFuture()
                                    .join();
            Runnable failed =
                    () ->
                            relay.completeSpot(record, 1, List.of(), failure)
                                    .toCompletableFuture()
                                    .join();
            for (int index = 0; index < 200; index++) {
                success.run();
                failed.run();
            }
            long successBytes = replayAllocatedBytes(success);
            long failureBytes = replayAllocatedBytes(failed);
            assertTrue(
                    successBytes < (long) packetName.length * REPLAYS_PER_WINDOW,
                    "Off must not decode or copy the diagnostic packet name: " + successBytes);
            assertEquals(
                    successBytes,
                    failureBytes,
                    "Off must add zero diagnostic allocations for a failed replay");
            registration.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
            assertTrue(
                    replayAllocatedBytes(failed)
                            > failureBytes + (long) packetName.length * REPLAYS_PER_WINDOW,
                    "enabled diagnostics must construct the packet name and failure report");
        }
    }

    private static final int REPLAYS_PER_WINDOW = 32;
    private static final int REPLAY_WINDOWS = 8;

    private static long replayAllocatedBytes(Runnable operation) {
        return PerCallAllocation.minWindow(
                () -> {
                    operation.run();
                    return null;
                },
                REPLAYS_PER_WINDOW,
                0,
                REPLAY_WINDOWS);
    }

    @Test
    void publishedStandaloneActorOpensFifoBeforeNormalization() {
        verifyStandaloneAdmission(false);
    }

    @Test
    void standaloneActorAdmissionFollowsHostRelocationAtStop() {
        verifyStandaloneAdmission(true);
    }

    private void verifyStandaloneAdmission(boolean stopping) {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        RoutingId sessionOwnerRid = RoutingId.from("session-owner");
        RoutingId sessionRid = RoutingId.from("session-a");
        long targetNodeGeneration = 17;
        String actorId = "actor-a";
        String actorAuthorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorAuthorityKey,
                                ZLinkPlacementObjectKind.ACTOR.value(),
                                actorId,
                                "player",
                                true,
                                4,
                                7));
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, actorId, 4, 7, true, new byte[] {1}, List.of());
        AuthorityState authority = new AuthorityState();
        var normalization = new CompletableFuture<Void>();
        ZLinkLocationRepository authorityStore =
                authority.proxy(
                        (key, value) ->
                                authority.firstMarkerWrite.isDone()
                                        ? normalization.thenApply(ignored -> value)
                                        : CompletableFuture.completedFuture(value));
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorAuthorityKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkActorAuthorityPayloadCodec()
                                                .encode(
                                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                                        "player",
                                                        actorId,
                                                        "room-a",
                                                        1,
                                                        1,
                                                        "source-owner",
                                                        12,
                                                        "mesh",
                                                        sourceRid,
                                                        11),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "actor-version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();
        List<String> operations = new CopyOnWriteArrayList<>();
        var publicationReads =
                authority.firstMarkerWrite.thenApply(ignored -> authority.reads.get());
        authority.firstMarkerWrite.thenRun(() -> operations.add("marker"));
        authority.firstCleanupRead.thenRun(() -> operations.add("normalize"));
        var actorBackend = new RestartActorBackend(operations);
        var actorStaging = new ZLinkStandaloneActorRelocationStagingOwner(actorBackend);
        CompletableFuture<Void> bindingRestore = new CompletableFuture<>();
        CompletableFuture<Void> bindingRestoreEntered = new CompletableFuture<>();
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        (kind, stableType) -> TestSpot.class,
                        (lane, queued) ->
                                CompletableFuture.failedFuture(
                                        new AssertionError("standalone Actor root has no backlog")),
                        new ZLinkSessionRelocationPeerClient(
                                sessionRouteNode(new ZLinkServiceM6BWireCodec(), operations)),
                        Duration.ofSeconds(1),
                        coordinator::normalizePublished,
                        null,
                        null,
                        authorityStore,
                        actorStaging,
                        null,
                        req ->
                                new ZLinkMovingSessions(null, req) {
                                    @Override
                                    CompletionStage<Void> install(Map<String, Long> generations) {
                                        assertEquals(
                                                java.util.Set.of(actorId), generations.keySet());
                                        operations.add("install-target-binding");
                                        bindingRestoreEntered.complete(null);
                                        return bindingRestore;
                                    }
                                });
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        "room-a",
                        "player",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(root),
                        participants,
                        List.of(
                                new ZLinkSpotRetireControl.SessionRouteFence(
                                        actorId,
                                        4,
                                        7,
                                        "actor-version-1",
                                        sessionOwnerRid,
                                        31,
                                        "session-owner-id",
                                        32,
                                        sessionRid,
                                        33)));

        endpoint.stage(
                        request,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> prepared, () -> null))
                .toCompletableFuture()
                .join();
        coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
        authority.reads.set(0);
        CompletionStage<Void> publishing =
                endpoint.publish(
                        request, endpoint.prepareCompletions(request, List.of(), Runnable::run));
        actorBackend.tasks.drainUntil(bindingRestoreEntered);
        assertFalse(publishing.toCompletableFuture().isDone());
        assertFalse(
                operations.contains("command44"), "route switch must await binding installation");
        assertFalse(authority.firstCleanupRead.isDone());
        var terminal = new CompletableFuture<Void>();
        try {
            if (stopping) {
                assertTrue(operations.contains("publish-actor"));
                assertFalse(operations.contains("open"));
                endpoint.bindStopDeadline(() -> true);
                bindingRestore.complete(null);
                actorBackend.tasks.drainUntil(publishing.handle((ignored, failure) -> null));
                assertFalse(authority.firstMarkerWrite.isDone());
                assertTrue(publishing.toCompletableFuture().isCompletedExceptionally());
                assertEquals(1, operations.stream().filter("open"::equals).count());
                return;
            }
            bindingRestore.complete(null);
            actorBackend.tasks.drainUntil(authority.firstCleanupRead);
            assertTrue(
                    operations.indexOf("install-target-binding") >= 0,
                    "missing target binding: " + operations);
            assertTrue(
                    operations.indexOf("install-target-binding") < operations.indexOf("command44"),
                    "binding must precede route switch: " + operations);
            assertTrue(authority.firstCleanupRead.isDone());
            assertEquals(
                    1,
                    publicationReads.join(),
                    "publication and command44 must share one committed owner read");
            assertFalse(publishing.toCompletableFuture().isDone());
            var source =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(sourceRid, 11, "source-owner", 12);
            var header =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false,
                            null,
                            0,
                            0,
                            1,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new ZLinkBackendActorRef(targetRid, actorId, 4),
                                    targetNodeGeneration,
                                    8,
                                    23));
            assertFalse(
                    endpoint.handleActor(
                            source,
                            header,
                            () -> opaqueJournal(new byte[] {1}),
                            List.of(),
                            null,
                            ignored -> {},
                            ignored -> {}),
                    "an adopted published stage must leave ingress to the live Actor");

            var admission = new CompletableFuture<Void>();
            var handled = new CompletableFuture<Void>();
            actorBackend.actorRuntime.submitActorDispatch(
                    null,
                    actorId,
                    () -> {
                        handled.complete(null);
                        return terminal;
                    },
                    admission,
                    null,
                    null);
            actorBackend.tasks.drainUntil(admission);
            assertTrue(admission.isDone() && !admission.isCompletedExceptionally());
            actorBackend.tasks.drainUntil(handled);
            assertFalse(
                    publishing.toCompletableFuture().isDone(),
                    "publication remains in progress during normalization");
            assertEquals(
                    List.of(
                            "prepare-actor",
                            "publish-actor",
                            "install-target-binding",
                            "command44",
                            "marker",
                            "open",
                            "normalize"),
                    operations);
            normalization.complete(null);
            actorBackend.tasks.drainUntil(publishing);
            publishing.toCompletableFuture().join();
            assertFalse(terminal.isDone(), "publication must not await handler terminal");
            terminal.complete(null);
            actorBackend.drain();
        } finally {
            terminal.complete(null);
            bindingRestore.complete(null);
            normalization.complete(null);
            actorBackend.drain();
            var closed = actorBackend.actorRuntime.closeAsync().toCompletableFuture();
            try {
                actorBackend.tasks.drainUntil(closed);
            } finally {
                actorBackend.rawSession.close();
            }
        }
    }

    private static final class TransientStoreFailure extends RuntimeException
            implements ZLinkLocationStoreFailure {
        TransientStoreFailure(String message) {
            super(message);
        }
    }

    @Test
    void standaloneHostMoveAndAggregatePublishRetryAuthorityReadAfterCommit() throws Exception {
        RoutingId sourceRid = RoutingId.from("retry-source");
        RoutingId targetRid = RoutingId.from("retry-target");
        long targetNodeGeneration = 17;
        String actorId = "retry-actor";
        String actorKey = ZLinkAuthorityKeyCodec.actor(actorId);
        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorKey,
                                ZLinkPlacementObjectKind.ACTOR.value(),
                                actorId,
                                "player",
                                true,
                                4,
                                7));
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, actorId, 4, 7, true, new byte[] {1}, List.of());
        AuthorityState authority = new AuthorityState();
        var storeFailures = new AtomicBoolean(true);
        var failNextRead = new AtomicBoolean(false);
        ZLinkLocationRepository baseStore = authority.proxy();
        ZLinkLocationRepository flakyStore =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("read")
                                            && actorKey.equals(args[0])
                                            && failNextRead.get()
                                            && storeFailures.compareAndSet(true, false)) {
                                        authority.reads.incrementAndGet();
                                        return CompletableFuture.failedFuture(
                                                new TransientStoreFailure("transient read"));
                                    }
                                    return method.invoke(baseStore, args);
                                });
        var coordinator = new ZLinkAggregateRelocationCoordinator(flakyStore, ignored -> true);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkActorAuthorityPayloadCodec()
                                                .encode(
                                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                                        "player",
                                                        actorId,
                                                        "room-a",
                                                        1,
                                                        1,
                                                        "source-owner",
                                                        12,
                                                        "mesh",
                                                        sourceRid,
                                                        11),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "actor-version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();
        var actorBackend = new RestartActorBackend(new CopyOnWriteArrayList<>());
        var actorStaging = new ZLinkStandaloneActorRelocationStagingOwner(actorBackend);
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        (kind, stableType) -> TestSpot.class,
                        (lane, queued) -> CompletableFuture.completedFuture(null),
                        null,
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> CompletableFuture.completedFuture(null),
                        null,
                        null,
                        flakyStore,
                        actorStaging,
                        null,
                        req -> new ZLinkMovingSessions(null, req));
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        "room-a",
                        "player",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(root),
                        participants,
                        List.of());
        try {
            endpoint.stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> null))
                    .toCompletableFuture()
                    .join();
            coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
            authority.reads.set(0);
            failNextRead.set(true);
            var publishing =
                    endpoint.publish(
                                    request,
                                    endpoint.prepareCompletions(request, List.of(), Runnable::run))
                            .toCompletableFuture();
            actorBackend.tasks.drainUntil(publishing);
            publishing.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(storeFailures.get());
            assertTrue(authority.reads.get() >= 2, "post-commit authority read must retry");
        } finally {
            actorBackend.drain();
            var closed = actorBackend.actorRuntime.closeAsync().toCompletableFuture();
            try {
                actorBackend.tasks.drainUntil(closed);
            } finally {
                actorBackend.rawSession.close();
            }
        }
    }

    @Test
    void aggregatePublishRetriesAuthorityReadAfterCommit() throws Exception {
        RoutingId sourceRid = RoutingId.from("agg-retry-source");
        RoutingId targetRid = RoutingId.from("agg-retry-target");
        long targetNodeGeneration = 17;
        String spotId = "agg-retry-room";
        String spotKey = ZLinkAuthorityKeyCodec.spot(spotId);
        UUID aggregateId = UUID.randomUUID();
        var envelope =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        spotId,
                        3,
                        new byte[] {1},
                        true,
                        new byte[0],
                        List.of(),
                        Map.of());
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                spotKey, 2, spotId, "room", true, 3, 5));
        AuthorityState authority = new AuthorityState();
        var storeFailures = new AtomicBoolean(true);
        var failNextRead = new AtomicBoolean(false);
        ZLinkLocationRepository baseStore = authority.proxy();
        ZLinkLocationRepository flakyStore =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("read")
                                            && spotKey.equals(args[0])
                                            && failNextRead.get()
                                            && storeFailures.compareAndSet(true, false)) {
                                        authority.reads.incrementAndGet();
                                        return CompletableFuture.failedFuture(
                                                new TransientStoreFailure(
                                                        "transient aggregate read"));
                                    }
                                    return method.invoke(baseStore, args);
                                });
        var coordinator = new ZLinkAggregateRelocationCoordinator(flakyStore, ignored -> true);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        aggregateId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        spotKey,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        3,
                                        5,
                                        "version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(spotId, sourceRid),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                                        envelope, aggregateId, 5, 1, participants)),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, "room", 1),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        (kind, stableType) -> TestSpot.class,
                        (lane, queued) -> CompletableFuture.completedFuture(null),
                        null,
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> CompletableFuture.completedFuture(null),
                        null,
                        null,
                        flakyStore,
                        null,
                        null,
                        req -> new ZLinkMovingSessions(null, req));
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(aggregateId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        spotId,
                        "room",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(
                                prepared.request().rootPayload().bytes()),
                        participants,
                        List.of());
        endpoint.stage(
                        request,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> prepared, () -> null))
                .toCompletableFuture()
                .join();
        coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
        authority.reads.set(0);
        failNextRead.set(true);
        endpoint.publish(request, endpoint.prepareCompletions(request, List.of(), Runnable::run))
                .toCompletableFuture()
                .get(5, java.util.concurrent.TimeUnit.SECONDS);
        assertFalse(storeFailures.get());
        assertTrue(authority.reads.get() >= 2, "aggregate post-commit authority read must retry");
    }

    @Test
    void asynchronousActorPreparationPreservesTheAdoptedPrefixBeforeOrdinaryIngress() {
        var order = new ArrayList<String>();
        RestartActorBackend backend =
                new RestartActorBackend(new ArrayList<>()) {
                    @Override
                    public CompletionStage<Optional<LocalActorReply>> replay(
                            Object actor,
                            ZLinkStandaloneActorRelocationStagingOwner.Request request,
                            ZLinkActorAcceptedJournal.Record record) {
                        order.add(record.header().packetName());
                        return CompletableFuture.completedFuture(Optional.empty());
                    }
                };
        var owner = new ZLinkStandaloneActorRelocationStagingOwner(backend);
        var relocationId = UUID.randomUUID();
        WireRecord saved =
                ZLinkAcceptedJournalTestRecords.actor("actor-a", 1, "saved", Map.of(), new byte[0]);
        var root =
                decode(
                        ZLinkCanonicalActorRelocationEnvelope.encode(
                                relocationId,
                                "actor-a",
                                4,
                                7,
                                false,
                                new byte[0],
                                List.of(new ZLinkQueuedWireRecord(1, saved))));
        var request =
                new ZLinkStandaloneActorRelocationStagingOwner.Request(
                        relocationId, "actor-a", "player", 4, 7, false, "room-a");
        var staged = owner.stage(request, root).toCompletableFuture().join();
        owner.stageRelayedRecord(
                        staged,
                        ZLinkAcceptedJournalTestRecords.actor(
                                "actor-a", 2, "relay", Map.of(), new byte[0]))
                .toCompletableFuture()
                .join();
        owner.acceptIngress(
                staged,
                ZLinkAcceptedJournalTestRecords.actor(
                        "actor-a", 3, "temporary", Map.of(), new byte[0]),
                null,
                error -> {
                    throw new AssertionError(error);
                });
        var backlog =
                owner.closeDurableBacklog(
                        staged,
                        root,
                        (lane, queued) ->
                                owner.replayActor(
                                                staged,
                                                ZLinkActorAcceptedJournal.decode(queued.payload()))
                                        .thenApply(reply -> null));
        owner.publishHidden(backlog, 8).toCompletableFuture().join();
        var firstResolve =
                new CompletableFuture<
                        systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget
                                .ActivationSnapshot>();
        var calls = new AtomicInteger();
        var snapshot =
                new systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget
                        .ActivationSnapshot(null, backend.prepared.actor().context());
        backend.actorRuntime.setActorDispatchTargetResolver(
                actorId ->
                        calls.getAndIncrement() == 0
                                ? firstResolve
                                : CompletableFuture.completedFuture(snapshot));
        try {
            var adopted = owner.drainDurableBacklog(backlog).toCompletableFuture();
            assertFalse(
                    adopted.isDone(),
                    "first accepted record is still preparing its actual FIFO target");
            boolean stagedLate =
                    owner.acceptIngress(
                            staged,
                            ZLinkAcceptedJournalTestRecords.actor(
                                    "actor-a", 4, "late", Map.of(), new byte[0]),
                            null,
                            error -> {
                                throw new AssertionError(error);
                            });
            if (!stagedLate)
                backend.actorRuntime.submitActorDispatch(
                        "actor-a",
                        () -> {
                            order.add("late");
                            return CompletableFuture.completedFuture(null);
                        });
            firstResolve.complete(snapshot);
            adopted.join();
            owner.openAdmission(staged);
            backend.drain();
            assertEquals(List.of("saved", "relay", "temporary", "late"), order);
        } finally {
            firstResolve.complete(snapshot);
            if (!backend.operations.contains("open")) backend.openAdmission(backend.prepared);
            backend.drain();
            var closed = backend.actorRuntime.closeAsync().toCompletableFuture();
            try {
                backend.tasks.drainUntil(closed);
            } finally {
                backend.rawSession.close();
            }
        }
    }

    @Test
    void adoptedActorRecordRunsInsideTheExistingDeferredJoinHandlerScope() {
        var registered = new CompletableFuture<Void>();
        var handler = new CompletableFuture<Optional<LocalActorReply>>();
        var observed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        RestartActorBackend backend =
                new RestartActorBackend(new ArrayList<>()) {
                    @Override
                    public CompletionStage<Optional<LocalActorReply>> replay(
                            Object actor,
                            ZLinkStandaloneActorRelocationStagingOwner.Request request,
                            ZLinkActorAcceptedJournal.Record record) {
                        ((ZLinkActorRuntime.PreparedTransferredActor) actor)
                                .actor()
                                .context()
                                .joinSpot("next")
                                .defer();
                        registered.complete(null);
                        return handler;
                    }
                };
        var owner = new ZLinkStandaloneActorRelocationStagingOwner(backend);
        var relocationId = UUID.randomUUID();
        WireRecord saved =
                ZLinkAcceptedJournalTestRecords.actor(
                        "actor-a", 1, "deferred", Map.of(), new byte[0]);
        var root =
                decode(
                        ZLinkCanonicalActorRelocationEnvelope.encode(
                                relocationId,
                                "actor-a",
                                4,
                                7,
                                false,
                                new byte[0],
                                List.of(new ZLinkQueuedWireRecord(1, saved))));
        var request =
                new ZLinkStandaloneActorRelocationStagingOwner.Request(
                        relocationId, "actor-a", "player", 4, 7, false, "room-a");
        var staged = owner.stage(request, root).toCompletableFuture().join();
        var backlog =
                owner.closeDurableBacklog(
                        staged,
                        root,
                        (lane, queued) ->
                                owner.replayActor(
                                                staged,
                                                ZLinkActorAcceptedJournal.decode(queued.payload()))
                                        .whenComplete(
                                                (reply, failure) -> {
                                                    if (failure != null) observed.set(failure);
                                                })
                                        .thenApply(reply -> null));
        owner.publishHidden(backlog, 8).toCompletableFuture().join();
        try {
            var publication = owner.drainDurableBacklog(backlog).toCompletableFuture();
            var replay = publication.join().toCompletableFuture();
            assertFalse(registered.isDone());
            owner.openAdmission(staged);
            var outside =
                    assertThrows(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            () -> backend.prepared.actor().context().joinSpot("outside").defer());
            assertTrue(outside.getMessage().contains("open Framework handler scope"));
            backend.tasks.drainUntil(CompletableFuture.anyOf(registered, replay));
            assertTrue(
                    registered.isDone(),
                    "adopted record must retain the actual Actor handler scope");
            assertFalse(handler.isDone());
            var failure = new IllegalStateException("handler terminal after deferred registration");
            handler.completeExceptionally(failure);
            backend.tasks.drainUntil(replay.handle((ignored, error) -> null));
            assertTrue(replay.isCompletedExceptionally());
            assertSame(failure, observed.get());
        } finally {
            handler.completeExceptionally(new IllegalStateException("test cleanup"));
            if (!backend.operations.contains("open")) backend.openAdmission(backend.prepared);
            backend.drain();
            var closed = backend.actorRuntime.closeAsync().toCompletableFuture();
            try {
                backend.tasks.drainUntil(closed);
            } finally {
                backend.rawSession.close();
            }
        }
    }

    @RepeatedTest(20)
    void targetRestoresDurableBacklogOnlyAfterPublicationAndLifecycleOpen() {
        assertTargetRestoresDurableBacklog(false);
    }

    @Test
    void publishedTargetRetainsSourceReplyCapabilityUntilAdoptedHandlerFails() {
        assertTargetRestoresDurableBacklog(true);
    }

    @Test
    void aggregateActorCannotRunBeforeFinalSetupWithAnEagerActorExecutor() {
        assertTargetRestoresDurableBacklog(false, true);
    }

    @Test
    void aggregateAdmissionFollowsHostRelocationAtStop() {
        assertTargetRestoresDurableBacklog(false, false, true);
    }

    private void assertTargetRestoresDurableBacklog(boolean failHandler) {
        assertTargetRestoresDurableBacklog(failHandler, false);
    }

    private void assertTargetRestoresDurableBacklog(boolean failHandler, boolean eagerActorDrain) {
        assertTargetRestoresDurableBacklog(failHandler, eagerActorDrain, false);
    }

    private void assertTargetRestoresDurableBacklog(
            boolean failHandler, boolean eagerActorDrain, boolean stopping) {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        long targetNodeGeneration = 17;
        String spotId = "room-a";
        String actorId = "actor-a";
        String authorityKey = ZLinkAuthorityKeyCodec.spot(spotId);
        String actorAuthorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        AuthorityState authority = new AuthorityState();
        ZLinkLocationRepository authorityStore = authority.proxy();
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var envelope =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        spotId,
                        3,
                        new byte[] {1},
                        true,
                        new byte[0],
                        List.of(
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        actorId,
                                        "player",
                                        new byte[0],
                                        false,
                                        new ZLinkBackendActorRef(targetRid, actorId, 4))),
                        Map.of(
                                "actor:" + actorId,
                                List.of(
                                        new ZLinkQueuedWireRecord(
                                                1,
                                                ZLinkAcceptedJournalTestRecords.actor(
                                                        actorId,
                                                        0,
                                                        "first-push",
                                                        Map.of(),
                                                        new byte[] {1}))),
                                "spot",
                                List.of(
                                        new ZLinkQueuedWireRecord(1, acceptedSpotRecord(spotId, 1)),
                                        new ZLinkQueuedWireRecord(2, acceptedSpotRecord(spotId, 2)),
                                        new ZLinkQueuedWireRecord(
                                                3, acceptedSpotRecord(spotId, 3)))));
        UUID aggregateId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorAuthorityKey, 1, actorId, "player", false, 4, 7),
                        new ZLinkSpotRetireControl.ParticipantFence(
                                authorityKey, 2, spotId, "room", true, 3, 5));
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        aggregateId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorAuthorityKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(actorId, sourceRid),
                                        new byte[] {'[', ']'}),
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        authorityKey,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        3,
                                        5,
                                        "version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(spotId, sourceRid),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                                        envelope, aggregateId, 5, 1, participants)),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(
                                1,
                                1,
                                Optional.of(
                                        new ZLinkSpotTypeCapacityDelta(
                                                ZLinkPlacementObjectKind.USER_SPOT, "room", 1))),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();
        FakeStagingBackend backend = new FakeStagingBackend();
        var staging = new ZLinkUserSpotAggregateStagingOwner(backend);
        RoutingId sessionOwnerRid = RoutingId.from("session-owner");
        RoutingId sessionRid = RoutingId.from("session-a");
        var wire = new ZLinkServiceM6BWireCodec();
        ZLinkInternalMeshNode peer = sessionRouteNode(wire, backend.operations);
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        staging,
                        ignored -> TestSpot.class,
                        (lane, record) -> {
                            assertTrue(
                                    backend.live.isEmpty(),
                                    "accepted replay must finish before local publication");
                            backend.operations.add("replay:" + record.sequence());
                            return CompletableFuture.completedFuture(null);
                        },
                        new ZLinkSessionRelocationPeerClient(peer),
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> {
                            backend.operations.add("normalize");
                            return CompletableFuture.completedFuture(null);
                        });
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(aggregateId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        spotId,
                        "room",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(
                                prepared.request().rootPayload().bytes()),
                        participants,
                        List.of(
                                new ZLinkSpotRetireControl.SessionRouteFence(
                                        actorId,
                                        4,
                                        7,
                                        "actor-version-1",
                                        sessionOwnerRid,
                                        31,
                                        "session-owner-id",
                                        32,
                                        sessionRid,
                                        33)));

        endpoint.stage(
                        request,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> prepared, () -> null))
                .toCompletableFuture()
                .join();
        assertTrue(backend.live.isEmpty());

        AtomicInteger relays = new AtomicInteger();
        FakeStagingBackend recoveredBackend = new FakeStagingBackend(true);
        recoveredBackend.drainActorOnComplete = eagerActorDrain;
        var handlerTerminal = new CompletableFuture<List<byte[]>>();
        if (failHandler) recoveredBackend.requestReplay = handlerTerminal;
        var openAtCleanup =
                authority.firstCleanupRead.thenApply(ignored -> recoveredBackend.lifecycleOpen);
        var recoveredStaging = new ZLinkUserSpotAggregateStagingOwner(recoveredBackend);
        ZLinkInternalMeshNode recoveryPeer =
                ZLinkUserSpotRetireTargetFixture.recoveryNode(
                        wire,
                        recoveredBackend.operations,
                        relays,
                        new ArrayList<>(),
                        new ArrayList<>(),
                        new ArrayList<>());
        var recoveredEndpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        recoveredStaging,
                        (kind, stableType) -> TestSpot.class,
                        (lane, record) ->
                                CompletableFuture.failedFuture(
                                        new AssertionError(
                                                "restart recovery must use the production"
                                                        + " replayer")),
                        new ZLinkSessionRelocationPeerClient(recoveryPeer),
                        Duration.ofSeconds(1),
                        coordinator::normalizePublished,
                        null,
                        ZLinkSpotRetireControl.client(recoveryPeer),
                        authorityStore,
                        null,
                        null,
                        recoveredBackend::movingSessions);
        try {
            recoveredEndpoint
                    .stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> null))
                    .toCompletableFuture()
                    .join();
            List<byte[]> stagedReplies = new CopyOnWriteArrayList<>();
            AtomicInteger stagedFailures = new AtomicInteger();
            WireRecord stagedRecord = acceptedSpotRequest(spotId, 5);
            var stagedHeader =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            true,
                            43L,
                            301,
                            303,
                            1,
                            "source",
                            new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                    spotId, 3, targetRid, targetNodeGeneration, 5, 23));
            Message wrongSourcePart = Message.from("wrong-source");
            assertFalse(
                    recoveredEndpoint.handleSpot(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    sourceRid, 11, "wrong-owner", 12),
                            stagedHeader,
                            MetadataFrame.getDefaultInstance(),
                            () -> stagedRecord,
                            stagedRecord.size(),
                            List.of(wrongSourcePart),
                            null,
                            null,
                            ignored -> stagedFailures.incrementAndGet()));
            wrongSourcePart.close();
            assertTrue(
                    recoveredEndpoint.handleSpot(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    sourceRid, 11, "source-owner", 12),
                            stagedHeader,
                            MetadataFrame.getDefaultInstance(),
                            () -> stagedRecord,
                            stagedRecord.size(),
                            List.of(Message.from("target-staged-request")),
                            null,
                            reply -> {
                                stagedReplies.add(reply.getFirst().toByteArray());
                                reply.forEach(Message::close);
                            },
                            ignored -> stagedFailures.incrementAndGet()));
            assertTrue(stagedReplies.isEmpty());
            assertEquals(0, stagedFailures.get());
            WireRecord relayed = acceptedSpotRequest(spotId, 4);
            recoveredEndpoint.stageRelayedRecord(request, relayed).toCompletableFuture().join();
            var completions =
                    recoveredEndpoint.prepareCompletions(request, List.of(relayed), Runnable::run);
            coordinator
                    .commit(prepared, completions.acceptedRows(), OPEN)
                    .toCompletableFuture()
                    .join();
            var publication = recoveredEndpoint.publish(request, completions).toCompletableFuture();
            try {
                assertFalse(
                        publication.isDone(), "publication must await bound Session restoration");
                assertFalse(recoveredBackend.lifecycleOpen, "restoration must precede admission");
                assertEquals(0, recoveredBackend.admittedTurns, "replay must await restoration");
                assertFalse(recoveredBackend.operations.contains("command44"));
                if (stopping) {
                    recoveredBackend.executor.drainUntil(recoveredBackend.restoreStarted);
                    assertTrue(recoveredBackend.operations.contains("publish"));
                    recoveredEndpoint.bindStopDeadline(() -> true);
                }
            } finally {
                recoveredBackend.restoreRelease.complete(null);
            }
            recoveredBackend.executor.drainUntil(publication.handle((ignored, failure) -> null));
            if (stopping) {
                assertTrue(publication.isCompletedExceptionally());
                assertFalse(authority.firstMarkerWrite.isDone());
                assertTrue(recoveredBackend.lifecycleOpen);
            } else {
                publication.join();
            }
            recoveredBackend.executor.drain();
            if (!failHandler)
                recoveredBackend.executor.drainUntil(
                        CompletableFuture.allOf(
                                recoveredBackend.queuedTerminals.toArray(
                                        CompletableFuture[]::new)));
            if (eagerActorDrain)
                assertFalse(
                        recoveredBackend.queuedTerminals.stream()
                                .anyMatch(CompletableFuture::isCompletedExceptionally),
                        "first Actor handler must not run before final setup even when its executor"
                                + " drains immediately");
            if (failHandler) {
                assertFalse(
                        handlerTerminal.isDone(),
                        "publication must finish while adopted handler terminal is pending");
                assertEquals(0, relays.get());
                assertTrue(recoveredBackend.operations.contains("replay-request:4"));
                assertFalse(
                        recoveredBackend.operations.contains("replay-request:5"),
                        "the next Spot record must remain behind the pending handler terminal in"
                                + " its own FIFO");
                assertTrue(
                        recoveredBackend.operations.contains("actor-push"),
                        "the independent Actor FIFO must progress while that Spot terminal is"
                                + " pending");
                handlerTerminal.completeExceptionally(
                        new systems.zlink.framework.errors.ZLinkFrameworkException(
                                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                                "adopted request rejected"));
                // The replay terminal completes only after its failure relay to the source.
                recoveredBackend.executor.drainUntil(
                        CompletableFuture.allOf(
                                        recoveredBackend.queuedTerminals.toArray(
                                                CompletableFuture[]::new))
                                .handle((ignored, failure) -> null));
                assertTrue(
                        recoveredBackend.queuedTerminals.stream()
                                .anyMatch(CompletableFuture::isCompletedExceptionally),
                        "the original accepted handler terminal must remain failed after its error"
                                + " relay");
            }

            if (!stopping) assertEquals(Boolean.TRUE, openAtCleanup.getNow(null));
            assertEquals(List.of(actorId, "spot"), recoveredBackend.live);
            assertEquals(
                    List.of(
                            "prepare",
                            "restore",
                            "prepare-actor",
                            "publish-actor",
                            "publish",
                            "command44",
                            "timers",
                            "replay-send:1",
                            "replay-send:2",
                            "replay-send:3",
                            "replay-request:4",
                            "replay-request:5"),
                    recoveredBackend.operations.stream()
                            .filter(
                                    operation ->
                                            !operation.equals("actor-push")
                                                    && !operation.equals("complete-actor"))
                            .toList(),
                    "saved, relay and temporary work must remain durable until the"
                            + " target is published and its lifecycle admission is open");
            assertEquals(
                    1, recoveredBackend.operations.stream().filter("actor-push"::equals).count());
            assertEquals(
                    1,
                    recoveredBackend.operations.stream().filter("complete-actor"::equals).count());
            assertTrue(
                    recoveredBackend.operations.indexOf("complete-actor")
                            > recoveredBackend.operations.indexOf("timers"));
            assertTrue(
                    recoveredBackend.operations.indexOf("actor-push")
                            > recoveredBackend.operations.indexOf("complete-actor"));
            assertTrue(
                    recoveredBackend.operations.indexOf("actor-push")
                            > recoveredBackend.operations.indexOf("timers"),
                    "the independent Actor lane must execute only after final publication opens"
                            + " handlers");
            assertEquals(failHandler ? 0 : 1, stagedReplies.size());
            if (!failHandler) assertArrayEquals(new byte[] {9}, stagedReplies.getFirst());
            assertEquals(failHandler ? 1 : 0, stagedFailures.get());
            assertEquals(
                    1,
                    relays.get(),
                    "the preserved request reply must relay once without an ACK journal retry");
            assertEquals(
                    6,
                    recoveredBackend.admittedTurns,
                    "each saved, relay and temporary item owns one shared permit turn");
            assertEquals(
                    1,
                    recoveredBackend.maxActiveSpotTurns,
                    "Spot replay turns must not overlap within their own gate");
            recoveredBackend.rawSession.assertFirstPush();
        } finally {
            recoveredBackend.restoreRelease.complete(null);
            handlerTerminal.completeExceptionally(new IllegalStateException("test cleanup"));
            recoveredBackend.executor.drain();
            var closed = recoveredBackend.actorRuntime.closeAsync().toCompletableFuture();
            try {
                recoveredBackend.executor.drainUntil(closed);
            } finally {
                recoveredBackend.rawSession.close();
            }
        }
    }

    private static WireRecord acceptedSpotRecord(String spotId, int value) {
        return ZLinkAcceptedJournalTestRecords.spot(
                "source", spotId, 0, "packet-" + value, Map.of(), new byte[] {(byte) value});
    }

    private static ZLinkInternalMeshNode sessionRouteNode(
            ZLinkServiceM6BWireCodec wire, List<String> operations) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("sendSessionRelocationRoute")) {
                                var command =
                                        (ZLinkServiceM6BWireCodec.SessionRelocationRoute)
                                                arguments[1];
                                operations.add("command44");
                                return CompletableFuture.completedFuture(null);
                            }
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(proxy, arguments);
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    private static ZLinkInternalMeshNode recoveryNode(
            ZLinkServiceM6BWireCodec wire, List<String> operations, AtomicInteger relays) {
        return ZLinkUserSpotRetireTargetFixture.recoveryNode(
                wire,
                operations,
                relays,
                new CopyOnWriteArrayList<>(),
                new CopyOnWriteArrayList<>(),
                new CopyOnWriteArrayList<>());
    }

    private static class RestartActorBackend
            implements ZLinkStandaloneActorRelocationStagingOwner.Backend {
        @Override
        public CompletionStage<List<CompletableFuture<Void>>> admitBacklogPrefix(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                List<ZLinkQueuedWireRecord> records,
                BiFunction<
                                ZLinkQueuedWireRecord,
                                CompletableFuture<Void>,
                                Supplier<CompletionStage<Void>>>
                        replay) {
            if (records.isEmpty()) return CompletableFuture.completedFuture(List.of());
            var jobs =
                    new ZLinkApplicationJobQueue(
                            ZLinkApplicationJobQueueProfile.BALANCED,
                            OptionalLong.of(1),
                            new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
            return actorRuntime
                    .prepareTransferredActorDispatch(
                            (ZLinkActorRuntime.PreparedTransferredActor) actor)
                    .thenCompose(
                            dispatch ->
                                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                            dispatch.activation().relocationLane(),
                                            records,
                                            (record, terminal) -> {
                                                var operation = replay.apply(record, terminal);
                                                return () ->
                                                        ZLinkActorRuntimeTestAccess.runTurn(
                                                                actorRuntime,
                                                                request.actorId(),
                                                                operation);
                                            },
                                            jobs))
                    .whenComplete(
                            (accepted, failure) -> {
                                if (failure != null) jobs.close();
                                else
                                    CompletableFuture.allOf(
                                                    accepted.toArray(CompletableFuture[]::new))
                                            .whenComplete(
                                                    (ignored, terminalFailure) -> jobs.close());
                            });
        }

        private final List<String> operations;
        private final ZLinkManualExecutor tasks = new ZLinkManualExecutor();
        private ZLinkActorRuntime.PreparedTransferredActor prepared;
        private final ZLinkRelocationRawSessionFixture rawSession =
                new ZLinkRelocationRawSessionFixture();
        private final ZLinkActorRuntime actorRuntime =
                new ZLinkActorRuntime(
                        rawSession.node().spotNode(),
                        Map.of("player", BoundActorFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        new ZLinkLocationOptions(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.JSON,
                        null,
                        tasks);

        private void drain() {
            tasks.drain();
        }

        private RestartActorBackend(List<String> operations) {
            this.operations = operations;
        }

        @Override
        public CompletionStage<Object> prepare(
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                byte[] state,
                ZLinkRelocationCancellation cancellation) {
            operations.add("prepare-actor");
            return actorRuntime
                    .prepareRelocatedActor(
                            rawSession.node().spotNode().routingId().toString(),
                            request.actorId(),
                            request.stableType(),
                            new byte[0],
                            false,
                            null,
                            cancellation,
                            new ZLinkBackendActorRef(
                                    rawSession.node().spotNode().routingId(),
                                    request.actorId(),
                                    request.objectGeneration()))
                    .thenApply(
                            actor -> {
                                prepared = actor;
                                return actor;
                            });
        }

        @Override
        public CompletionStage<Optional<LocalActorReply>> replay(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                ZLinkActorAcceptedJournal.Record record) {
            return CompletableFuture.failedFuture(
                    new AssertionError("the direct-Join restart root has no accepted journal"));
        }

        @Override
        public CompletionStage<Void> publish(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                long targetOwnerGeneration) {
            operations.add("publish-actor");
            return actorRuntime
                    .publishPreparedTransferredActor(
                            (ZLinkActorRuntime.PreparedTransferredActor) actor)
                    .thenApply(ignored -> null);
        }

        @Override
        public void openAdmission(Object actor) {
            actorRuntime.completePreparedTransferredActor(
                    (ZLinkActorRuntime.PreparedTransferredActor) actor);
            operations.add("open");
        }

        @Override
        public CompletionStage<Void> discard(
                Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Test
    void aggregatePostCommitFailuresDiscardTargetAndReturnPermitViaReleaseUnpublishedTarget() {
        assertAggregatePostCommitFailureDiscardsTarget("advance-published");
        assertAggregatePostCommitFailureDiscardsTarget("authority-read");
        assertAggregatePostCommitFailureDiscardsTarget("second-actor-publish");
        assertAggregatePostCommitFailureDiscardsTarget("publish-spot");
    }

    private void assertAggregatePostCommitFailureDiscardsTarget(String failurePoint) {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        long targetNodeGeneration = 17;
        String spotId = "room-a";
        String firstActorId = "actor-a";
        String secondActorId = "actor-b";
        String authorityKey = ZLinkAuthorityKeyCodec.spot(spotId);
        String firstActorKey = ZLinkAuthorityKeyCodec.actor(firstActorId);
        String secondActorKey = ZLinkAuthorityKeyCodec.actor(secondActorId);
        var failRead = new java.util.concurrent.atomic.AtomicBoolean();
        AuthorityState authority = new AuthorityState();
        ZLinkLocationRepository authorityStore =
                authority.proxy(
                        (key, value) ->
                                failRead.get()
                                        ? CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "injected authority read failure"))
                                        : CompletableFuture.completedFuture(value));
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var envelope =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        spotId,
                        3,
                        new byte[] {1},
                        true,
                        new byte[0],
                        List.of(
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        firstActorId,
                                        "player",
                                        new byte[0],
                                        false,
                                        new ZLinkBackendActorRef(targetRid, firstActorId, 4)),
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        secondActorId,
                                        "player",
                                        new byte[0],
                                        false,
                                        new ZLinkBackendActorRef(targetRid, secondActorId, 4))),
                        Map.of());
        UUID aggregateId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                firstActorKey, 1, firstActorId, "player", false, 4, 7),
                        new ZLinkSpotRetireControl.ParticipantFence(
                                secondActorKey, 1, secondActorId, "player", false, 4, 7),
                        new ZLinkSpotRetireControl.ParticipantFence(
                                authorityKey, 2, spotId, "room", true, 3, 5));
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        aggregateId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        firstActorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(firstActorId, sourceRid),
                                        new byte[] {'[', ']'}),
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        secondActorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(secondActorId, sourceRid),
                                        new byte[] {'[', ']'}),
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        authorityKey,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        3,
                                        5,
                                        "version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(spotId, sourceRid),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                                        envelope, aggregateId, 5, 1, participants)),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(
                                2,
                                1,
                                Optional.of(
                                        new ZLinkSpotTypeCapacityDelta(
                                                ZLinkPlacementObjectKind.USER_SPOT, "room", 1))),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();
        var admission = new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1);
        var publishedActors = new CopyOnWriteArrayList<String>();
        var discardedActors = new CopyOnWriteArrayList<String>();
        var discardedSpots = new AtomicInteger();
        var backend =
                new FakeStagingBackend() {
                    @Override
                    public CompletionStage<Void> publishActor(
                            ZLinkUserSpotAggregateStagingOwner.PreparedSpot preparedSpot,
                            Object value,
                            String targetSpotId,
                            Long targetOwnerGeneration) {
                        String actorId = String.valueOf(value);
                        if ("second-actor-publish".equals(failurePoint)
                                && secondActorId.equals(actorId)) {
                            throw new IllegalStateException("injected second actor publish error");
                        }
                        publishedActors.add(actorId);
                        return super.publishActor(
                                preparedSpot, value, targetSpotId, targetOwnerGeneration);
                    }

                    @Override
                    public CompletionStage<Void> publishSpot(
                            ZLinkUserSpotAggregateStagingOwner.PreparedSpot preparedSpot) {
                        if ("publish-spot".equals(failurePoint)) {
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("injected publishSpot failure"));
                        }
                        return super.publishSpot(preparedSpot);
                    }

                    @Override
                    public CompletionStage<Void> discardActor(Object value) {
                        String actorId = String.valueOf(value);
                        publishedActors.remove(actorId);
                        discardedActors.add(actorId);
                        return super.discardActor(value);
                    }

                    @Override
                    public CompletionStage<Void> discardSpot(
                            ZLinkUserSpotAggregateStagingOwner.PreparedSpot preparedSpot) {
                        discardedSpots.incrementAndGet();
                        return super.discardSpot(preparedSpot);
                    }
                };
        var staging = new ZLinkUserSpotAggregateStagingOwner(backend, admission);
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        staging,
                        ignored -> TestSpot.class,
                        (lane, record) -> CompletableFuture.completedFuture(null),
                        new ZLinkSessionRelocationPeerClient(
                                sessionRouteNode(
                                        new ZLinkServiceM6BWireCodec(), backend.operations)),
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> CompletableFuture.completedFuture(null));
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(aggregateId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        spotId,
                        "room",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(
                                prepared.request().rootPayload().bytes()),
                        participants,
                        List.of());

        endpoint.stage(
                        request,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> prepared, () -> null))
                .toCompletableFuture()
                .join();
        var heldFailures = new CopyOnWriteArrayList<Throwable>();
        var heldHeader =
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        true,
                        43L,
                        301,
                        303,
                        1,
                        "source",
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                spotId, 3, targetRid, targetNodeGeneration, 5, 23));
        var heldRecord = acceptedSpotRequest(spotId, 1);
        assertTrue(
                endpoint.handleSpot(
                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                sourceRid, 11, "source-owner", 12),
                        heldHeader,
                        MetadataFrame.getDefaultInstance(),
                        () -> heldRecord,
                        heldRecord.size(),
                        List.of(Message.from("held")),
                        null,
                        ignored -> {},
                        heldFailures::add));
        assertEquals(1, admission.snapshot().active(), failurePoint);
        coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();

        if ("advance-published".equals(failurePoint)) {
            endpoint.releaseUnpublishedTarget(request.fence()).toCompletableFuture().join();
            assertEquals(0, admission.snapshot().active(), failurePoint);
            assertTrue(publishedActors.isEmpty(), failurePoint);
            assertEquals(List.of(secondActorId, firstActorId), discardedActors, failurePoint);
            assertEquals(1, discardedSpots.get(), failurePoint);
            assertEquals(1, heldFailures.size(), failurePoint);
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                    heldFailures.getFirst())
                            .kind(),
                    failurePoint);
            return;
        }
        if ("authority-read".equals(failurePoint)) {
            failRead.set(true);
        }
        var publishFailure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                endpoint.publish(
                                                request,
                                                endpoint.prepareCompletions(
                                                        request, List.of(), Runnable::run))
                                        .toCompletableFuture()
                                        .join(),
                        failurePoint);
        assertTrue(publishFailure.getCause() instanceof IllegalStateException, failurePoint);
        assertEquals(
                1,
                admission.snapshot().active(),
                "final cleanup is owned by publishCommittedTarget, not publish(): " + failurePoint);
        assertTrue(heldFailures.isEmpty(), failurePoint);
        if ("second-actor-publish".equals(failurePoint)) {
            assertEquals(List.of(firstActorId), publishedActors, failurePoint);
        } else if ("publish-spot".equals(failurePoint)) {
            assertEquals(List.of(firstActorId, secondActorId), publishedActors, failurePoint);
        }
        endpoint.releaseUnpublishedTarget(request.fence()).toCompletableFuture().join();
        assertEquals(0, admission.snapshot().active(), failurePoint);
        assertTrue(
                publishedActors.isEmpty(),
                "already-published actors in a failed publishHidden must be rolled back: "
                        + failurePoint);
        assertEquals(List.of(secondActorId, firstActorId), discardedActors, failurePoint);
        assertEquals(1, discardedSpots.get(), failurePoint);
        assertEquals(1, heldFailures.size(), failurePoint);
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                ((systems.zlink.framework.errors.ZLinkFrameworkException) heldFailures.getFirst())
                        .kind(),
                failurePoint);
    }

    @Test
    void standaloneActorFailureCleanupHappensOnlyAtReleaseUnpublishedTargetAndSkipsPublished() {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        long targetNodeGeneration = 17;
        String actorId = "actor-cleanup";
        String actorAuthorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorAuthorityKey,
                                ZLinkPlacementObjectKind.ACTOR.value(),
                                actorId,
                                "player",
                                true,
                                4,
                                7));
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, actorId, 4, 7, true, new byte[] {1}, List.of());
        var failRead = new java.util.concurrent.atomic.AtomicBoolean();
        AuthorityState authority = new AuthorityState();
        ZLinkLocationRepository authorityStore =
                authority.proxy(
                        (key, value) ->
                                failRead.get()
                                        ? CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "injected authority read failure"))
                                        : CompletableFuture.completedFuture(value));
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorAuthorityKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkActorAuthorityPayloadCodec()
                                                .encode(
                                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                                        "player",
                                                        actorId,
                                                        "room-a",
                                                        1,
                                                        1,
                                                        "source-owner",
                                                        12,
                                                        "mesh",
                                                        sourceRid,
                                                        11),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "actor-version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();
        var admission = new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1);
        var failPublish = new java.util.concurrent.atomic.AtomicBoolean();
        var discardedActors = new CopyOnWriteArrayList<String>();
        var actorBackend =
                new RestartActorBackend(new CopyOnWriteArrayList<>()) {
                    @Override
                    public CompletionStage<Void> publish(
                            Object actor,
                            ZLinkStandaloneActorRelocationStagingOwner.Request req,
                            long targetOwnerGeneration) {
                        if (failPublish.get()) {
                            throw new IllegalStateException("injected actor publish failure");
                        }
                        return super.publish(actor, req, targetOwnerGeneration);
                    }

                    @Override
                    public CompletionStage<Void> discard(
                            Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request req) {
                        discardedActors.add(req.actorId());
                        return super.discard(actor, req);
                    }
                };
        var actorStaging = new ZLinkStandaloneActorRelocationStagingOwner(actorBackend, admission);
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        (kind, stableType) -> TestSpot.class,
                        (lane, queued) -> CompletableFuture.completedFuture(null),
                        new ZLinkSessionRelocationPeerClient(
                                sessionRouteNode(
                                        new ZLinkServiceM6BWireCodec(),
                                        new CopyOnWriteArrayList<>())),
                        Duration.ofSeconds(1),
                        (attempt, cancellation) -> {
                            attempt.firstMarker().complete(null);
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("post-open normalize failed"));
                        },
                        null,
                        null,
                        authorityStore,
                        actorStaging,
                        null,
                        req -> new ZLinkMovingSessions(null, req));
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        "room-a",
                        "player",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(root),
                        participants,
                        List.of());

        // Failure before openActorAdmission leaves cleanup to releaseUnpublishedTarget.
        endpoint.stage(
                        request,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> prepared, () -> null))
                .toCompletableFuture()
                .join();
        assertEquals(1, admission.snapshot().active());
        coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
        // Failure inside drainAndPublish before markPublished leaves cleanup to
        // releaseUnpublishedTarget (not publishActor).
        failPublish.set(true);
        assertThrows(
                java.util.concurrent.CompletionException.class,
                () ->
                        endpoint.publish(
                                        request,
                                        endpoint.prepareCompletions(
                                                request, List.of(), Runnable::run))
                                .toCompletableFuture()
                                .join());
        failPublish.set(false);
        assertEquals(
                1,
                admission.snapshot().active(),
                "publishActor must not release permit before publishCommittedTarget");
        endpoint.releaseUnpublishedTarget(request.fence()).toCompletableFuture().join();
        assertEquals(0, admission.snapshot().active());
        assertEquals(List.of(actorId), discardedActors);

        // After openActorAdmission completes, a later failure and releaseUnpublishedTarget leave
        // the already-published Actor stage untouched.
        failRead.set(false);
        String secondActorId = "actor-cleanup-open";
        String secondActorKey = ZLinkAuthorityKeyCodec.actor(secondActorId);
        UUID secondId = UUID.randomUUID();
        var secondParticipants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                secondActorKey,
                                ZLinkPlacementObjectKind.ACTOR.value(),
                                secondActorId,
                                "player",
                                true,
                                4,
                                7));
        var secondRoot =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        secondId, secondActorId, 4, 7, true, new byte[] {1}, List.of());
        var secondStoreRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        secondId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        secondActorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkActorAuthorityPayloadCodec()
                                                .encode(
                                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                                        "player",
                                                        secondActorId,
                                                        "room-a",
                                                        1,
                                                        1,
                                                        "source-owner",
                                                        12,
                                                        "mesh",
                                                        sourceRid,
                                                        11),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(secondRoot),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "actor-version-1");
        authority.seed(secondStoreRequest);
        var secondPrepared =
                coordinator.prepare(secondStoreRequest, OPEN).toCompletableFuture().join();
        var secondRequest =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(secondId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        "room-a",
                        "player",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(secondRoot),
                        secondParticipants,
                        List.of());
        endpoint.stage(
                        secondRequest,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> secondPrepared, () -> null))
                .toCompletableFuture()
                .join();
        coordinator.commit(secondPrepared, List.of(), OPEN).toCompletableFuture().join();
        var publishing =
                endpoint.publish(
                                secondRequest,
                                endpoint.prepareCompletions(
                                        secondRequest, List.of(), Runnable::run))
                        .toCompletableFuture();
        ((RestartActorBackend) actorBackend).tasks.drain();
        assertThrows(java.util.concurrent.CompletionException.class, publishing::join);
        assertEquals(0, admission.snapshot().active());
        endpoint.releaseUnpublishedTarget(secondRequest.fence()).toCompletableFuture().join();
        assertEquals(0, admission.snapshot().active());
        assertEquals(List.of(actorId), discardedActors);
        ((RestartActorBackend) actorBackend).rawSession.close();
    }

    @Test
    void aggregateRelocationSendsCommand44BeforeOpenAdmissionAndNormalization() throws Exception {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        RoutingId sessionOwnerRid = RoutingId.from("session-owner-node");
        RoutingId sessionRid = RoutingId.from("session-agg");
        long targetNodeGeneration = 17;
        String spotId = "room-order";
        String actorId = "actor-order";
        String authorityKey = ZLinkAuthorityKeyCodec.spot(spotId);
        String actorKey = ZLinkAuthorityKeyCodec.actor(actorId);
        AuthorityState authority = new AuthorityState();
        ZLinkLocationRepository authorityStore =
                authority.proxy((key, value) -> CompletableFuture.completedFuture(value));
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var envelope =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        spotId,
                        3,
                        new byte[] {1},
                        true,
                        new byte[0],
                        List.of(
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        actorId,
                                        "player",
                                        new byte[0],
                                        false,
                                        new ZLinkBackendActorRef(targetRid, actorId, 4))),
                        Map.of());
        UUID aggregateId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorKey, 1, actorId, "player", false, 4, 7),
                        new ZLinkSpotRetireControl.ParticipantFence(
                                authorityKey, 2, spotId, "room", true, 3, 5));
        byte[] root =
                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                        envelope, aggregateId, 5, 1, participants);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        aggregateId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(actorId, sourceRid),
                                        new byte[] {'[', ']'}),
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        authorityKey,
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        3,
                                        5,
                                        "version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourceAuthority(spotId, sourceRid),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(
                                1,
                                1,
                                Optional.of(
                                        new ZLinkSpotTypeCapacityDelta(
                                                ZLinkPlacementObjectKind.USER_SPOT, "room", 1))),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();

        var events = new CopyOnWriteArrayList<String>();
        authority.firstCleanupRead.thenRun(() -> events.add("normalize"));
        var route44Sent = new CompletableFuture<Void>();
        var openGate = new CompletableFuture<Void>();
        var backend =
                new FakeStagingBackend() {
                    @Override
                    public CompletionStage<Void> resumeIngress(
                            ZLinkUserSpotAggregateStagingOwner.PreparedSpot preparedSpot,
                            ZLinkUserSpotAggregateStagingOwner.IngressHold ingressHold,
                            Runnable beforeDispatch) {
                        events.add("resumeIngress");
                        return openGate.thenRun(beforeDispatch);
                    }

                    @Override
                    public CompletionStage<Void> publishActor(
                            ZLinkUserSpotAggregateStagingOwner.PreparedSpot preparedSpot,
                            Object value,
                            String targetSpotId,
                            Long targetOwnerGeneration) {
                        events.add("publishActor");
                        return super.publishActor(
                                preparedSpot, value, targetSpotId, targetOwnerGeneration);
                    }

                    @Override
                    public CompletionStage<Void> publishSpot(
                            ZLinkUserSpotAggregateStagingOwner.PreparedSpot preparedSpot) {
                        events.add("publishSpot");
                        return super.publishSpot(preparedSpot);
                    }

                    @Override
                    public void completeActor(Object value) {
                        super.completeActor(value);
                        events.add("completeActor");
                    }
                };
        var routeNode =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("sendSessionRelocationRoute")) {
                                        events.add("command44");
                                        route44Sent.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getDeclaringClass() == Object.class) {
                                        return method.invoke(proxy, arguments);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var installNode =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName()
                                            .equals("installRelocatingActorBoundSession")) {
                                        events.add("sessions.install");
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getDeclaringClass() == Object.class) {
                                        return method.invoke(proxy, arguments);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(backend),
                        (kind, stableType) -> TestSpot.class,
                        (lane, record) -> CompletableFuture.completedFuture(null),
                        new ZLinkSessionRelocationPeerClient(routeNode),
                        Duration.ofSeconds(1),
                        coordinator::normalizePublished,
                        null,
                        null,
                        authorityStore,
                        null,
                        null,
                        request -> new ZLinkMovingSessions(installNode, request));
        var sessionRoute =
                new ZLinkSpotRetireControl.SessionRouteFence(
                        actorId,
                        4,
                        7,
                        "store-version-1",
                        sessionOwnerRid,
                        21,
                        "session-owner",
                        22,
                        sessionRid,
                        31);
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(aggregateId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        spotId,
                        "room",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(root),
                        participants,
                        List.of(sessionRoute));

        endpoint.stage(
                        request,
                        new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                () -> prepared, () -> null))
                .toCompletableFuture()
                .join();
        coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
        var publishing =
                endpoint.publish(
                                request,
                                endpoint.prepareCompletions(request, List.of(), Runnable::run))
                        .toCompletableFuture();
        // Command 44 must be sent before openAdmission completes.
        route44Sent.get(5, TimeUnit.SECONDS);
        assertFalse(publishing.isDone(), "openAdmission must wait on resumeIngress");
        assertFalse(authority.firstCleanupRead.isDone());

        // An early arrival after command 44 must bypass the closed staging queue.
        var actorMessage =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        false,
                        1L,
                        0,
                        1,
                        0,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(targetRid, actorId, 4),
                                targetNodeGeneration,
                                8,
                                23),
                        null);
        assertFalse(
                endpoint.handleActor(
                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                sessionOwnerRid, 21, "session-owner", 22),
                        actorMessage,
                        () ->
                                ZLinkAcceptedJournalTestRecords.actor(
                                        actorId, 1, "early", Map.of(), new byte[0]),
                        List.of(),
                        null,
                        ignored -> {},
                        ignored -> {}));

        openGate.complete(null);
        publishing.get(5, TimeUnit.SECONDS);

        assertTrue(events.indexOf("publishActor") >= 0, events.toString());
        assertTrue(events.indexOf("publishSpot") >= 0, events.toString());
        assertTrue(
                events.indexOf("publishActor") < events.indexOf("sessions.install"),
                events.toString());
        assertTrue(
                events.indexOf("publishSpot") < events.indexOf("sessions.install"),
                events.toString());
        assertTrue(
                events.indexOf("sessions.install") < events.indexOf("command44"),
                events.toString());
        assertTrue(
                events.indexOf("command44") < events.indexOf("resumeIngress"), events.toString());
        assertTrue(
                events.indexOf("resumeIngress") < events.indexOf("completeActor"),
                events.toString());
        assertTrue(
                events.indexOf("completeActor") < events.indexOf("normalize"), events.toString());
    }

    @Test
    void standaloneActorRelocationSendsCommand44BeforeOpenAdmissionAndNormalization()
            throws Exception {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        RoutingId sessionOwnerRid = RoutingId.from("session-owner-node");
        RoutingId sessionRid = RoutingId.from("session-standalone");
        long targetNodeGeneration = 17;
        String actorId = "actor-order-standalone";
        String actorAuthorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorAuthorityKey,
                                ZLinkPlacementObjectKind.ACTOR.value(),
                                actorId,
                                "player",
                                true,
                                4,
                                7));
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, actorId, 4, 7, true, new byte[] {1}, List.of());
        AuthorityState authority = new AuthorityState();
        ZLinkLocationRepository authorityStore =
                authority.proxy((key, value) -> CompletableFuture.completedFuture(value));
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorAuthorityKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkActorAuthorityPayloadCodec()
                                                .encode(
                                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                                        "player",
                                                        actorId,
                                                        "room-a",
                                                        1,
                                                        1,
                                                        "source-owner",
                                                        12,
                                                        "mesh",
                                                        sourceRid,
                                                        11),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "actor-version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();

        var events = new CopyOnWriteArrayList<String>();
        authority.firstCleanupRead.thenRun(() -> events.add("normalize"));
        authority.firstMarkerWrite.thenRun(() -> events.add("marker"));
        var actorBackend = new RestartActorBackend(events);
        var routeNode =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("sendSessionRelocationRoute")) {
                                        events.add("command44");
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getDeclaringClass() == Object.class) {
                                        return method.invoke(proxy, arguments);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var installNode =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName()
                                            .equals("installRelocatingActorBoundSession")) {
                                        events.add("sessions.install");
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getDeclaringClass() == Object.class) {
                                        return method.invoke(proxy, arguments);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        (kind, stableType) -> TestSpot.class,
                        (lane, queued) -> CompletableFuture.completedFuture(null),
                        new ZLinkSessionRelocationPeerClient(routeNode),
                        Duration.ofSeconds(1),
                        coordinator::normalizePublished,
                        null,
                        null,
                        authorityStore,
                        new ZLinkStandaloneActorRelocationStagingOwner(actorBackend),
                        null,
                        req -> new ZLinkMovingSessions(installNode, req));
        var sessionRoute =
                new ZLinkSpotRetireControl.SessionRouteFence(
                        actorId,
                        4,
                        7,
                        "store-version-1",
                        sessionOwnerRid,
                        21,
                        "session-owner",
                        22,
                        sessionRid,
                        31);
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        "room-a",
                        "player",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(root),
                        participants,
                        List.of(sessionRoute));

        try {
            endpoint.stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> null))
                    .toCompletableFuture()
                    .join();
            coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
            var publishing =
                    endpoint.publish(
                                    request,
                                    endpoint.prepareCompletions(request, List.of(), Runnable::run))
                            .toCompletableFuture();
            actorBackend.tasks.drain();
            publishing.get(5, TimeUnit.SECONDS);

            assertTrue(events.indexOf("publish-actor") >= 0, events.toString());
            assertTrue(
                    events.indexOf("publish-actor") < events.indexOf("sessions.install"),
                    events.toString());
            assertTrue(
                    events.indexOf("sessions.install") < events.indexOf("command44"),
                    events.toString());
            assertTrue(events.indexOf("command44") < events.indexOf("marker"), events.toString());
            assertTrue(events.indexOf("marker") < events.indexOf("open"), events.toString());
            assertTrue(events.indexOf("open") < events.indexOf("normalize"), events.toString());
            assertTrue(prepared.firstAuthority().isDone());
        } finally {
            actorBackend.rawSession.close();
        }
    }

    @Test
    void standaloneActorRelocationOpensAdmissionAndNormalizesWhenCommand44Fails() throws Exception {
        RoutingId sourceRid = RoutingId.from("route-fail-source");
        RoutingId targetRid = RoutingId.from("route-fail-target");
        RoutingId sessionOwnerRid = RoutingId.from("route-fail-session-owner");
        RoutingId sessionRid = RoutingId.from("route-fail-session");
        long targetNodeGeneration = 33;
        String actorId = "actor-route-fail";
        String actorAuthorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actorAuthorityKey,
                                ZLinkPlacementObjectKind.ACTOR.value(),
                                actorId,
                                "player",
                                true,
                                4,
                                7));
        var root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId, actorId, 4, 7, true, new byte[] {1}, List.of());
        AuthorityState authority = new AuthorityState();
        ZLinkLocationRepository authorityStore =
                authority.proxy((key, value) -> CompletableFuture.completedFuture(value));
        var coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);
        var storeRequest =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relocationId,
                        1,
                        1,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        actorAuthorityKey,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        4,
                                        7,
                                        "actor-version-1",
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        new ZLinkActorAuthorityPayloadCodec()
                                                .encode(
                                                        ZLinkActorAuthorityPayloadCodec.State.READY,
                                                        "player",
                                                        actorId,
                                                        "room-a",
                                                        1,
                                                        1,
                                                        "source-owner",
                                                        12,
                                                        "mesh",
                                                        sourceRid,
                                                        11),
                                        new byte[] {'[', ']'})),
                        ZLinkRelocationStreamFixture.receive(root),
                        new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
                        targetNodeGeneration,
                        new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                        new ZLinkLocationOwnerToken("target-owner", 23),
                        "actor-version-1");
        authority.seed(storeRequest);
        var prepared = coordinator.prepare(storeRequest, OPEN).toCompletableFuture().join();

        var events = new CopyOnWriteArrayList<String>();
        authority.firstCleanupRead.thenRun(() -> events.add("normalize"));
        authority.firstMarkerWrite.thenRun(() -> events.add("marker"));
        var actorBackend = new RestartActorBackend(events);
        var routeNode =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("sendSessionRelocationRoute")) {
                                        events.add("command44-fail");
                                        return CompletableFuture.failedFuture(
                                                systems.zlink.framework.runtime.messaging
                                                        .ZLinkFrameworkErrorOrigin.framework(
                                                        systems.zlink.framework.errors
                                                                .ZLinkFrameworkErrorKind
                                                                .UNAVAILABLE,
                                                        "session host unreachable"));
                                    }
                                    if (method.getDeclaringClass() == Object.class) {
                                        return method.invoke(proxy, arguments);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var installNode =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName()
                                            .equals("installRelocatingActorBoundSession")) {
                                        events.add("sessions.install");
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (method.getDeclaringClass() == Object.class) {
                                        return method.invoke(proxy, arguments);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        targetRid,
                        targetNodeGeneration,
                        coordinator,
                        new ZLinkUserSpotAggregateStagingOwner(new FakeStagingBackend()),
                        (kind, stableType) -> TestSpot.class,
                        (lane, queued) -> CompletableFuture.completedFuture(null),
                        new ZLinkSessionRelocationPeerClient(routeNode),
                        Duration.ofSeconds(1),
                        coordinator::normalizePublished,
                        null,
                        null,
                        authorityStore,
                        new ZLinkStandaloneActorRelocationStagingOwner(actorBackend),
                        null,
                        req -> new ZLinkMovingSessions(installNode, req));
        var sessionRoute =
                new ZLinkSpotRetireControl.SessionRouteFence(
                        actorId,
                        4,
                        7,
                        "store-version-1",
                        sessionOwnerRid,
                        21,
                        "session-owner",
                        22,
                        sessionRid,
                        31);
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1),
                        sourceRid,
                        11,
                        "source-owner",
                        12,
                        targetRid,
                        targetNodeGeneration,
                        "target-owner",
                        23,
                        "mesh",
                        "room-a",
                        "player",
                        false,
                        true,
                        ZLinkRelocationStreamFixture.receive(root),
                        participants,
                        List.of(sessionRoute));

        try {
            endpoint.stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> null))
                    .toCompletableFuture()
                    .join();
            coordinator.commit(prepared, List.of(), OPEN).toCompletableFuture().join();
            var publishing =
                    endpoint.publish(
                                    request,
                                    endpoint.prepareCompletions(request, List.of(), Runnable::run))
                            .toCompletableFuture();
            actorBackend.tasks.drain();
            publishing.get(5, TimeUnit.SECONDS);

            assertTrue(events.indexOf("command44-fail") >= 0, events.toString());
            assertTrue(
                    events.indexOf("command44-fail") < events.indexOf("marker"), events.toString());
            assertTrue(events.indexOf("marker") < events.indexOf("open"), events.toString());
            assertTrue(events.indexOf("open") < events.indexOf("normalize"), events.toString());
            assertTrue(prepared.firstAuthority().isDone());
        } finally {
            actorBackend.rawSession.close();
        }
    }
}
