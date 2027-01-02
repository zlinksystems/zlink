package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkStandaloneActorRelocationSourceBuilderTest {
    private static final java.time.Instant STAGE_DEADLINE =
            java.time.Instant.parse("2100-01-01T00:00:00Z");
    private static final ZLinkStoreCancellation NEVER = () -> false;
    private static final String MESH = "actor-retire-source";
    private static final String ACTOR_TYPE = "player";
    private static final RoutingId SOURCE_RID = RoutingId.from("actor-source");
    private static final RoutingId TARGET_RID = RoutingId.from("actor-target");

    @org.junit.jupiter.api.AfterEach
    void clearCaptureCheck() {
        SnapshotAdapter.captureCheck.set(null);
    }

    @Test
    void sealAndCaptureEmptySealMapsDeadlineClosingAndOtherToPublicOutcomes() throws Exception {
        SnapshotAdapter.captured.set(null);
        var locations = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    host.actorManager()
                            .create("actor-seal-cases", ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get());
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease(
                                                    "actor-seal-target", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            repository
                    .updateMeshNode(descriptor(targetOwner), ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();
            var builder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableActorFactories(),
                            runtime,
                            null);
            var queue =
                    runtime.actorSessions()
                            .actors
                            .actorRelocationLaneAsync("actor-seal-cases")
                            .toCompletableFuture()
                            .get();

            // Creation can publish its result before the Actor turn releases the queue.
            queue.awaitQuiescence().toCompletableFuture().get(5, TimeUnit.SECONDS);

            // 1) Other failure: an already-sealed queue causes empty seal without deadline or
            // closing.
            var heldSeal = queue.trySealRelocation().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(heldSeal.isPresent());
            try {
                var otherFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        builder.prepare(
                                                        "actor-seal-cases",
                                                        rollingToVersionOne(),
                                                        NEVER)
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertInstanceOf(IllegalStateException.class, otherFailure.getCause());
                assertFalse(
                        otherFailure.getCause()
                                instanceof ZLinkUserSpotRetireRuntime.RelocationBlockedException);
            } finally {
                heldSeal.orElseThrow();
                queue.abortRelocation(heldSeal.orElseThrow()).toCompletableFuture().join();
            }

            // 2) Deadline elapsed while waiting for seal (cancellation flips true when
            // sealAndCapture checks it after admit completes).
            var deadlineSeal =
                    queue.trySealRelocation().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(deadlineSeal.isPresent());
            var deadlineBuilder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableActorFactories(),
                            runtime,
                            null);
            ZLinkStoreCancellation cancelAtSeal =
                    () ->
                            StackWalker.getInstance()
                                    .walk(
                                            frames ->
                                                    frames.anyMatch(
                                                            frame ->
                                                                    frame.getClassName()
                                                                                    .equals(
                                                                                            ZLinkStandaloneActorRelocationSourceBuilder
                                                                                                    .class
                                                                                                    .getName())
                                                                            && frame.getMethodName()
                                                                                    .contains(
                                                                                            "sealAndCapture")));
            try {
                var deadlineFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        deadlineBuilder
                                                .prepare(
                                                        "actor-seal-cases",
                                                        rollingToVersionOne(),
                                                        cancelAtSeal)
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                var blocked =
                        assertInstanceOf(
                                ZLinkUserSpotRetireRuntime.RelocationBlockedException.class,
                                deadlineFailure.getCause());
                assertEquals(
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason
                                .DEADLINE_EXCEEDED,
                        blocked.reason());
            } finally {
                queue.abortRelocation(deadlineSeal.orElseThrow()).toCompletableFuture().join();
            }

            // 3) Host closing before seal completes yields SHUTDOWN_REQUESTED.
            var closingSeal =
                    queue.trySealRelocation().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(closingSeal.isPresent());
            try {
                runtime.beginClose();
                var closingFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        builder.prepare(
                                                        "actor-seal-cases",
                                                        rollingToVersionOne(),
                                                        NEVER)
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                var blockedClosing =
                        assertInstanceOf(
                                ZLinkUserSpotRetireRuntime.RelocationBlockedException.class,
                                closingFailure.getCause());
                assertEquals(
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason
                                .SHUTDOWN_REQUESTED,
                        blockedClosing.reason());
            } finally {
                queue.abortRelocation(closingSeal.orElseThrow()).toCompletableFuture().join();
            }
        }
    }

    @Test
    void capturesEntryActorAndRestoresSourceQueueAfterPrecommitAbort() throws Exception {
        SnapshotAdapter.captured.set(null);
        var locations = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            var created =
                    host.actorManager()
                            .create("actor-a", ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get();
            assertInstanceOf(ZLinkActorCreateResult.Created.class, created);
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(nodeRegistration.routingId()))
                            .findFirst()
                            .orElseThrow();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease(
                                                    "actor-target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            repository
                    .updateMeshNode(descriptor(targetOwner), ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();

            var coordinator = new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
            var builder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            coordinator,
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableActorFactories(),
                            runtime,
                            null);

            SnapshotAdapter.captureCheck.set(
                    () ->
                            systems.zlink.framework.runtime.internal.locations
                                    .ZLinkProviderAuthorityRepositoryTestAccess
                                    .assertRelocationPhase(
                                            locations,
                                            ZLinkAuthorityKeyCodec.actor("actor-a"),
                                            "preparing"));
            var prepared =
                    builder.prepare("actor-a", rollingToVersionOne(), NEVER)
                            .toCompletableFuture()
                            .get()
                            .orElseThrow();

            assertNotNull(SnapshotAdapter.captured.get());
            assertTrue(runtime.actorSessions().localActor("actor-a").isPresent());
            var decoded =
                    ZLinkCanonicalActorRelocationEnvelope.decode(
                            ZLinkRelocationStreamFixture.decode(
                                    prepared.stageRequest().relocationPayload()),
                            prepared.targetRequest().relocationId(),
                            "actor-a",
                            true);
            assertArrayEquals(new byte[] {7, 2, 6}, decoded.state());
            assertEquals(prepared.targetRequest().objectGeneration(), decoded.objectGeneration());
            assertEquals(
                    17,
                    ZLinkRelocationStreamFixture.decode(prepared.stageRequest().relocationPayload())
                            .applicationVersion());
            assertEquals(1, prepared.stageRequest().fence().aggregateGeneration());

            WireRecord acceptedRecord =
                    ZLinkAcceptedJournalTestRecords.actor(
                            "actor-a", 51, "accepted-reply", Map.of(), new byte[] {7});
            var replyRoutes = runtime.relocationReplyRoutes;
            AtomicInteger replies = new AtomicInteger();
            replyRoutes.registerActor(
                    acceptedRecord,
                    "actor-a",
                    prepared.targetRequest().objectGeneration(),
                    parts -> {
                        replies.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    },
                    CompletableFuture::failedFuture,
                    () -> {});
            AtomicInteger sourceExecutions = new AtomicInteger();
            var sourceOperation =
                    ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                    runtime.actorSessions()
                                            .actorRelocationLaneAsync("actor-a")
                                            .toCompletableFuture()
                                            .join(),
                                    acceptedRecord,
                                    () -> {
                                        sourceExecutions.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    () -> {},
                                    null)
                            .toCompletableFuture();
            AtomicInteger relays = new AtomicInteger();
            AtomicInteger acceptedRelays = new AtomicInteger();
            ZLinkRelocationTransitionClient relayClient =
                    (ZLinkRelocationTransitionClient)
                            Proxy.newProxyInstance(
                                    ZLinkRelocationTransitionClient.class.getClassLoader(),
                                    new Class<?>[] {ZLinkRelocationTransitionClient.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("relay")) {
                                            relays.incrementAndGet();
                                            WireRecord relayed = (WireRecord) args[2];
                                            if (acceptedRecord.header().equals(relayed.header())
                                                    && java.util.Arrays.equals(
                                                            acceptedRecord.payload(),
                                                            relayed.payload())) {
                                                acceptedRelays.incrementAndGet();
                                            }
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        throw new AssertionError("unexpected control request");
                                    });
            prepared.relayCapturedIngress(
                            relayClient, Duration.ofSeconds(5), new CompletableFuture<>())
                    .toCompletableFuture()
                    .get();
            int firstRelayCount = relays.get();
            assertEquals(1, acceptedRelays.get());
            prepared.relayCapturedIngress(
                            relayClient, Duration.ofSeconds(5), new CompletableFuture<>())
                    .toCompletableFuture()
                    .get();
            assertEquals(firstRelayCount, relays.get());
            assertEquals(
                    ZLinkSpotRelocationReplyRoutes.Ack.TERMINAL_RECEIVED,
                    replyRoutes
                            .relay(
                                    new ZLinkSpotRelocationReplyRoutes.Relay(
                                            new ZLinkSpotRelocationReplyRoutes.OperationId(1, 2),
                                            51,
                                            "actor-a",
                                            prepared.targetRequest().objectGeneration(),
                                            "journal-owner",
                                            1,
                                            RoutingId.from("journal-node"),
                                            1,
                                            9,
                                            1,
                                            0,
                                            List.of(new byte[] {7})),
                                    TARGET_RID)
                            .toCompletableFuture()
                            .get());
            assertEquals(1, replies.get());
            assertEquals(0, sourceExecutions.get());
            assertFalse(sourceOperation.isDone());

            prepared.abort().toCompletableFuture().get();
            systems.zlink.framework.runtime.internal.locations
                    .ZLinkProviderAuthorityRepositoryTestAccess.assertRelocationPhase(
                    locations,
                    systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.actor(
                            "actor-a"),
                    "");
            sourceOperation.get();
            assertEquals(1, sourceExecutions.get());

            assertTrue(runtime.actorSessions().localActor("actor-a").isPresent());
        }
    }

    @Test
    void sourceLeaseExpirySharesPendingRetainClaim() throws Exception {
        SnapshotAdapter.captured.set(null);
        var locations = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    host.actorManager()
                            .create("actor-b", ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get());
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .getFirst();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease(
                                                    "actor-target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            repository
                    .updateMeshNode(descriptor(targetOwner), ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();
            var builder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            new ZLinkAggregateRelocationCoordinator(repository, ignored -> true),
                            runtime.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    registration, ZLinkHandlerActivator.reflection()),
                            nodeRegistration.relocatableActorFactories(),
                            runtime,
                            null);
            var prepared =
                    builder.prepare("actor-b", rollingToVersionOne(), NEVER)
                            .toCompletableFuture()
                            .get()
                            .orElseThrow();
            var actorRuntime = runtime.actorSessions().actors;
            ZLinkStateLane lane =
                    systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess.dispatchLane(
                            actorRuntime);
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> release = new CompletableFuture<>();
            assertTrue(
                    lane.tryPost(
                            () -> {
                                entered.complete(null);
                                return release;
                            }));
            entered.join();
            try {
                ZLinkRelocationTransitionClient client =
                        (ZLinkRelocationTransitionClient)
                                java.lang.reflect.Proxy.newProxyInstance(
                                        ZLinkRelocationTransitionClient.class.getClassLoader(),
                                        new Class<?>[] {ZLinkRelocationTransitionClient.class},
                                        (proxy, method, args) -> {
                                            if (method.getName().equals("relay")) {
                                                return CompletableFuture.completedFuture(null);
                                            }
                                            throw new AssertionError("unexpected control request");
                                        });
                CompletableFuture<Void> relay =
                        prepared.relayCapturedIngress(
                                        client, Duration.ofSeconds(5), new CompletableFuture<>())
                                .toCompletableFuture();
                assertFalse(relay.isDone());
                CompletableFuture<Void> expired =
                        prepared.discardAfterSourceLeaseExpiry().toCompletableFuture();
                assertFalse(expired.isDone());
                release.complete(null);
                expired.get();
                assertTrue(relay.isCompletedExceptionally());
            } finally {
                release.complete(null);
            }
        }
    }

    @Test
    void productionTargetStagesPostCutRequestUntilPhase4AndReplaysAfterAdmission()
            throws Exception {
        SnapshotAdapter.captured.set(null);
        var locations = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(locations);
        DefaultZLinkFrameworkOptions options = options(locations);
        var registration = options.registration();
        var nodeRegistration = registration.meshNodes().getFirst();
        try (ZLinkFrameworkRuntime host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkSpotRuntime runtime =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    host.actorManager()
                            .create("actor-b", ACTOR_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get());
            ZLinkMeshNodeDescriptor source =
                    repository
                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items()
                            .getFirst();
            ZLinkLocationOwnerToken targetOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease(
                                                    "actor-target-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .get())
                            .token();
            repository
                    .updateMeshNode(descriptor(targetOwner), ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get();

            var coordinator = new ZLinkAggregateRelocationCoordinator(repository, ignored -> true);
            var adapters =
                    new ZLinkRelocationAdapterRegistry(
                            registration, ZLinkHandlerActivator.reflection());
            var builder =
                    new ZLinkStandaloneActorRelocationSourceBuilder(
                            MESH,
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            repository,
                            systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture
                                    .resolver(repository),
                            coordinator,
                            runtime.actorSessions(),
                            adapters,
                            nodeRegistration.relocatableActorFactories(),
                            runtime,
                            null);
            var prepared =
                    builder.prepare("actor-b", rollingToVersionOne(), NEVER)
                            .toCompletableFuture()
                            .get()
                            .orElseThrow();
            long objectGeneration = prepared.targetRequest().objectGeneration();
            long sourceOwnerGeneration = prepared.targetRequest().sourceAuthorityOwnerGeneration();
            ActorTargetBackend targetBackend = new ActorTargetBackend();
            AtomicInteger targetReplayed = new AtomicInteger();
            var actorStaging = new ZLinkStandaloneActorRelocationStagingOwner(targetBackend);
            AtomicReference<ZLinkCanonicalRelocationStateMachine> sourceMachine =
                    new AtomicReference<>();
            AtomicReference<ZLinkCanonicalRelocationStateMachine> targetMachine =
                    new AtomicReference<>();
            ZLinkInternalMeshNode sourceTransport =
                    canonicalTransport(
                            nodeRegistration.routingId(),
                            source.lifecycleGeneration(),
                            targetMachine);
            ZLinkInternalMeshNode targetTransport =
                    canonicalTransport(TARGET_RID, 9, sourceMachine);
            var actorJoin =
                    new ZLinkActorJoinCanonicalAdapter(
                            ZLinkFrameworkRuntimeTestAccess.actors(host), runtime);
            var endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            TARGET_RID,
                            9,
                            coordinator,
                            unusedSpotStaging(),
                            (kind, stableType) -> null,
                            (lane, record) -> {
                                assertEquals("actor:actor-b", lane);
                                assertTrue(
                                        ZLinkActorAcceptedJournal.decode(record.payload())
                                                .header()
                                                .packetName()
                                                .startsWith("post-freeze"));
                                targetReplayed.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            null,
                            Duration.ZERO,
                            (preparedAuthority, cancellation) ->
                                    coordinator.normalizePublished(preparedAuthority, cancellation),
                            null,
                            ZLinkSpotRetireControl.client(targetTransport),
                            repository,
                            actorStaging,
                            actorJoin,
                            ignored -> ZLinkMovingSessions.NONE);
            sourceMachine.set(
                    new ZLinkCanonicalRelocationStateMachine(
                            sourceTransport,
                            MESH,
                            nodeRegistration.entrySpotId(),
                            repository,
                            coordinator,
                            ZLinkSpotRuntimeTestAccess.unusedRelocationTarget()));
            targetMachine.set(
                    new ZLinkCanonicalRelocationStateMachine(
                            targetTransport,
                            MESH,
                            "actor-target-entry-00000000-0000-4000-8000-000000000001",
                            repository,
                            coordinator,
                            endpoint));
            Duration timeout = Duration.ofSeconds(5);
            sourceMachine
                    .get()
                    .stage(TARGET_RID, prepared.stageRequest(), timeout, STAGE_DEADLINE)
                    .toCompletableFuture()
                    .get();
            List<CompletableFuture<Void>> accepted = new java.util.ArrayList<>();
            AtomicInteger released = new AtomicInteger();
            for (int index = 0; index < 1025; index++) {
                WireRecord suffixRecord =
                        ZLinkAcceptedJournalTestRecords.actor(
                                "actor-b",
                                0,
                                "post-freeze-" + index,
                                Map.of(),
                                new byte[] {(byte) index});
                accepted.add(
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        runtime.actorSessions()
                                                .actorRelocationLaneAsync("actor-b")
                                                .toCompletableFuture()
                                                .join(),
                                        suffixRecord,
                                        () -> fail("source must not execute transferred ingress"),
                                        released::incrementAndGet,
                                        null)
                                .toCompletableFuture());
            }
            WireRecord lateRecord =
                    ZLinkAcceptedJournalTestRecords.actor(
                            "actor-b", 0, "post-freeze-late", Map.of(), new byte[] {10});
            AtomicBoolean lateReleased = new AtomicBoolean();
            CompletableFuture<Void> lateAccepted =
                    ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                    runtime.actorSessions()
                                            .actorRelocationLaneAsync("actor-b")
                                            .toCompletableFuture()
                                            .join(),
                                    lateRecord,
                                    () -> fail("late source ingress must remain held"),
                                    () -> lateReleased.set(true),
                                    null)
                            .toCompletableFuture();
            assertTrue(accepted.stream().noneMatch(CompletableFuture::isDone));
            assertFalse(lateAccepted.isDone());
            assertEquals(0, released.get());
            assertFalse(lateReleased.get());
            var settlement =
                    new CompletableFuture<ZLinkRelocationTransitionClient.AuthoritySettlement>();
            prepared.relayCapturedIngress(sourceMachine.get(), timeout, settlement)
                    .toCompletableFuture()
                    .get();
            assertTrue(prepared.pendingDrainWork().isEmpty());

            WireRecord stagedTargetRecord =
                    ZLinkAcceptedJournalTestRecords.actor(
                            "actor-b", 41, "target-staged", Map.of(), new byte[] {11});
            AtomicInteger targetIngressFailures = new AtomicInteger();
            List<String> targetIngressReplies = new java.util.concurrent.CopyOnWriteArrayList<>();
            assertTrue(
                    endpoint.handleActor(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    nodeRegistration.routingId(),
                                    source.lifecycleGeneration(),
                                    source.ownerId(),
                                    source.leaseGeneration()),
                            new ZLinkServiceM6BWireCodec.ActorMessage(
                                    true,
                                    41L,
                                    211,
                                    223,
                                    1,
                                    null,
                                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                            new systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkBackendActorRef(
                                                    TARGET_RID, "actor-b", objectGeneration),
                                            9,
                                            sourceOwnerGeneration,
                                            targetOwner.leaseGeneration())),
                            () -> stagedTargetRecord,
                            List.of(Message.from("target-staged-payload")),
                            null,
                            reply -> {
                                try {
                                    var replay =
                                            ActorPacketFrames.decodeRoutedReply(
                                                    ZLinkActorAcceptedJournal.decode(
                                                                    stagedTargetRecord)
                                                            .header(),
                                                    reply.getFirst());
                                    try (var payload = replay.payload()) {
                                        assertEquals(ZLinkStreamCodec.RAW, replay.codec());
                                        targetIngressReplies.add(payload.toUtf8String());
                                    }
                                } finally {
                                    reply.forEach(Message::close);
                                }
                            },
                            ignored -> targetIngressFailures.incrementAndGet()));
            assertEquals(0, targetIngressFailures.get());
            assertTrue(
                    targetIngressReplies.isEmpty(),
                    "the request must stay staged before target publish");

            sourceMachine
                    .get()
                    .publish(TARGET_RID, prepared.stageRequest().fence(), timeout)
                    .toCompletableFuture()
                    .get();
            assertEquals(
                    0,
                    targetReplayed.get(),
                    "standalone Actor records must replay through the Actor staging owner");
            targetBackend.terminals.toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(1027, targetBackend.replayedPackets.size());
            for (int index = 0; index < 1_025; index++) {
                assertEquals("post-freeze-" + index, targetBackend.replayedPackets.get(index));
            }
            assertEquals("post-freeze-late", targetBackend.replayedPackets.get(1_025));
            assertEquals("target-staged", targetBackend.replayedPackets.getLast());
            assertEquals(List.of("target-staged-reply"), targetIngressReplies);
            settlement.complete(
                    new ZLinkRelocationTransitionClient.AuthoritySettlement(
                            ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                            (ZLinkAuthoritySnapshot)
                                    repository
                                            .read(ZLinkAuthorityKeyCodec.actor("actor-b"), NEVER)
                                            .toCompletableFuture()
                                            .get()));
            prepared.completeSourceQueueCommit().toCompletableFuture().get();
            CompletableFuture.allOf(accepted.toArray(CompletableFuture[]::new))
                    .get(3, TimeUnit.SECONDS);
            lateAccepted.get();
            assertEquals(1025, released.get());
            assertTrue(lateReleased.get());
            prepared.cleanupLocal().toCompletableFuture().get();
            prepared.discardInitialAfterCommit().toCompletableFuture().get();

            assertTrue(targetBackend.published.get());
            assertTrue(targetBackend.admitted.get());
            assertEquals(1_027, targetBackend.admittedTurns.get());
            assertEquals(1, targetBackend.maxActiveTurns.get());
            ZLinkAuthoritySnapshot authority =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(ZLinkAuthorityKeyCodec.actor("actor-b"), NEVER)
                                    .toCompletableFuture()
                                    .get());
            assertEquals(objectGeneration, authority.objectGeneration());
            assertEquals(sourceOwnerGeneration + 1, authority.authorityOwnerGeneration());
        }
    }

    private static DefaultZLinkFrameworkOptions options(ZLinkInMemoryLocationRepository locations) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        var mesh =
                options.addRouteMesh(MESH)
                        .setRoutingIdPrefix(SOURCE_RID.toString())
                        .listen("inproc://actor-retire-source");
        mesh.channelName(MESH).server();
        mesh.objects()
                .server()
                .addEntrySpot(ActorCreationEntry.class)
                .addActorFactory(
                        ACTOR_TYPE,
                        TestActor.class,
                        TestActorFactory.class,
                        factory -> factory.preserveStateWith(SnapshotAdapter.class));
        options.validate();
        return options;
    }

    private static ZLinkMeshNodeDescriptor descriptor(ZLinkLocationOwnerToken owner) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                TARGET_RID,
                9,
                1,
                "inproc://actor-retire-target",
                Map.of(MESH, 100),
                17,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                ACTOR_TYPE,
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("actor-target-entry-00000000-0000-4000-8000-000000000001"),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 64),
                        new ZLinkCapacityUsage(0, 0, 64),
                        List.of()),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.now());
    }

    private static ZLinkRelocationTargetPolicy rollingToVersionOne() {
        return new ZLinkRelocationTargetPolicy(
                systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode.ROLLING_UPDATE,
                0,
                Optional.empty(),
                17,
                candidate -> true);
    }

    private static ZLinkUserSpotAggregateStagingOwner unusedSpotStaging() {
        return new ZLinkUserSpotAggregateStagingOwner(
                new ZLinkUserSpotAggregateStagingOwner.StagingBackend() {
                    @Override
                    public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
                        return CompletableFuture.failedFuture(
                                new AssertionError("unused aggregate Actor dispatch"));
                    }

                    @Override
                    public CompletionStage<Void> enqueueIngress(
                            PreparedSpot spot,
                            List<QueuedTurn> dispatches,
                            String lane,
                            java.util.function.Supplier<WireRecord> record,
                            long recordSizeHint,
                            java.util.function.Supplier<CompletionStage<Void>> turn,
                            CompletableFuture<Void> admission) {
                        var failure =
                                new AssertionError(
                                        "Actor-only fixture must not dispatch aggregate backlog");
                        admission.completeExceptionally(failure);
                        return CompletableFuture.failedFuture(failure);
                    }

                    private AssertionError unused() {
                        return new AssertionError(
                                "User Spot staging must not handle an Actor root");
                    }

                    @Override
                    public CompletionStage<PreparedSpot> prepareSpot(
                            ZLinkUserSpotAggregateStagingOwner.Request request) {
                        return CompletableFuture.failedFuture(unused());
                    }

                    @Override
                    public CompletionStage<Void> restoreSpot(
                            PreparedSpot spot,
                            ZLinkUserSpotAggregateStagingOwner.Request request,
                            ZLinkRelocationCancellation cancellation) {
                        return CompletableFuture.failedFuture(unused());
                    }

                    @Override
                    public CompletionStage<Object> prepareActor(
                            ZLinkUserSpotAggregateStagingOwner.ActorParticipant actor,
                            ZLinkRelocationCancellation cancellation) {
                        return CompletableFuture.failedFuture(unused());
                    }

                    @Override
                    public CompletionStage<Void> publishSpot(PreparedSpot spot) {
                        throw unused();
                    }

                    @Override
                    public CompletionStage<Void> publishActor(
                            PreparedSpot preparedSpot,
                            Object actor,
                            String targetSpotId,
                            Long targetOwnerGeneration) {
                        throw unused();
                    }

                    @Override
                    public void completeActor(Object actor) {
                        throw unused();
                    }

                    @Override
                    public void publishTimers(PreparedSpot spot) {
                        throw unused();
                    }

                    @Override
                    public CompletionStage<Void> discardActor(Object actor) {
                        return CompletableFuture.failedFuture(unused());
                    }

                    @Override
                    public CompletionStage<Void> discardSpot(PreparedSpot spot) {
                        throw unused();
                    }
                });
    }

    private static ZLinkInternalMeshNode canonicalTransport(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer) {
        var status =
                new systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus(
                        systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState.READY,
                        localRid,
                        MESH,
                        "",
                        generation,
                        1,
                        0,
                        1,
                        1,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0);
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            return switch (method.getName()) {
                                case "observePeerRoute" ->
                                        new ZLinkInternalMeshNode.PeerRouteObservation(1, true);
                                case "onStateChanged", "onPeerStateChanged" -> {
                                    ((Runnable)
                                                    arguments[
                                                            method.getName()
                                                                            .equals(
                                                                                    "onStateChanged")
                                                                    ? 0
                                                                    : 1])
                                            .run();
                                    yield (AutoCloseable) () -> {};
                                }
                                case "status" -> status;
                                case "requestCanonicalRelocationPrepare" -> {
                                    byte[] encoded =
                                            ZLinkCanonicalRelocationProtocolTest.prepareHead(
                                                    arguments[1]);
                                    var reply =
                                            ZLinkCanonicalRelocationProtocolTest.applyControl(
                                                    peer.get(),
                                                    localRid,
                                                    1L,
                                                    ZLinkCanonicalRelocationProtocolTest.command(
                                                            encoded),
                                                    encoded);
                                    ((CompletableFuture<Void>) arguments[3]).complete(null);
                                    yield reply.thenApply(
                                            ZLinkCanonicalRelocationProtocolTest::replyRecord);
                                }
                                case "sendCanonicalRelocationControl" ->
                                        ZLinkCanonicalRelocationProtocolTest.deliverControl(
                                                peer.get(),
                                                localRid,
                                                ZLinkCanonicalRelocationProtocolTest.wireFrames(
                                                        arguments));
                                default ->
                                        throw new UnsupportedOperationException(method.getName());
                            };
                        });
    }

    private static final class ActorTargetBackend
            implements ZLinkStandaloneActorRelocationStagingOwner.Backend {
        private final AtomicBoolean published = new AtomicBoolean();
        private final AtomicBoolean admitted = new AtomicBoolean();
        private final List<String> replayedPackets =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private final AtomicInteger admittedTurns = new AtomicInteger();
        private final AtomicInteger activeTurns = new AtomicInteger();
        private final AtomicInteger maxActiveTurns = new AtomicInteger();

        @Override
        public CompletionStage<Object> prepare(
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                byte[] state,
                ZLinkRelocationCancellation cancellation) {
            assertArrayEquals(new byte[] {7, 2, 6}, state);
            return CompletableFuture.completedFuture(new ZLinkActorRelocationTestQueue());
        }

        @Override
        public CompletionStage<Optional<LocalActorReply>> replay(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                ZLinkActorAcceptedJournal.Record record) {
            assertTrue(published.get());
            assertTrue(admitted.get(), "durable Actor backlog ran before lifecycle admission");
            replayedPackets.add(record.header().packetName());
            return CompletableFuture.completedFuture(
                    record.header().packetName().equals("target-staged")
                            ? Optional.of(
                                    new LocalActorReply(
                                            Message.from("target-staged-reply"),
                                            ZLinkStreamCodec.RAW))
                            : Optional.empty());
        }

        private CompletionStage<Void> terminals = CompletableFuture.completedFuture(null);

        @Override
        public CompletionStage<List<CompletableFuture<Void>>> admitBacklogPrefix(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                List<ZLinkQueuedWireRecord> records,
                java.util.function.BiFunction<
                                ZLinkQueuedWireRecord,
                                CompletableFuture<Void>,
                                java.util.function.Supplier<CompletionStage<Void>>>
                        replay) {
            return ((ZLinkActorRelocationTestQueue) actor)
                    .admit(
                            records,
                            (record, terminal) -> {
                                var operation = replay.apply(record, terminal);
                                return () -> {
                                    admittedTurns.incrementAndGet();
                                    int active = activeTurns.incrementAndGet();
                                    maxActiveTurns.accumulateAndGet(active, Math::max);
                                    return operation
                                            .get()
                                            .whenComplete(
                                                    (ignored, failure) ->
                                                            activeTurns.decrementAndGet());
                                };
                            })
                    .thenApply(
                            accepted -> {
                                terminals =
                                        CompletableFuture.allOf(
                                                accepted.toArray(CompletableFuture[]::new));
                                return accepted;
                            });
        }

        @Override
        public CompletionStage<Void> publish(
                Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            assertTrue(published.compareAndSet(false, true));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void openAdmission(Object actor) {
            assertTrue(published.get());
            assertTrue(
                    replayedPackets.isEmpty(),
                    "durable backlog must not run before lifecycle admission");
            assertTrue(admitted.compareAndSet(false, true));
            ((ZLinkActorRelocationTestQueue) actor).open();
        }

        @Override
        public CompletionStage<Void> discard(
                Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            return ((ZLinkActorRelocationTestQueue) actor).discard();
        }
    }

    public static final class TestActor implements ZLinkActor {
        private final ZLinkActorContext context;

        public TestActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class TestActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new TestActor(context));
        }
    }

    public static final class SnapshotAdapter implements ZLinkActorRelocationAdapter<TestActor> {
        private static final AtomicReference<TestActor> captured = new AtomicReference<>();

        private static final AtomicReference<Runnable> captureCheck = new AtomicReference<>();

        @Override
        public CompletionStage<byte[]> capture(
                TestActor actor, ZLinkRelocationCancellation cancellation) {
            Runnable check = captureCheck.getAndSet(null);
            if (check != null) check.run();
            captured.set(actor);
            return CompletableFuture.completedFuture(new byte[] {7, 2, 6});
        }

        @Override
        public CompletionStage<Void> restore(
                TestActor actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    /** An Entry Spot that accepts every Actor type, so the node can create new Actors. */
    public static final class ActorCreationEntry
            implements systems.zlink.framework.spots.ZLinkEntrySpot<
                    systems.zlink.framework.actors.ZLinkActor> {
        private final systems.zlink.framework.spots.ZLinkEntrySpotContext context;

        public ActorCreationEntry(systems.zlink.framework.spots.ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public systems.zlink.framework.spots.ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> onJoinedActor(
                systems.zlink.framework.actors.ZLinkActor actor) {
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> onLeaveActor(
                systems.zlink.framework.actors.ZLinkActor actor) {
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }
    }
}
