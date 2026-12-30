package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.internal.drain.AsyncDrainProbe;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.IngressHold;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;

import zlink.framework.service.v1.ServiceWireV1;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

final class ZLinkUserSpotAggregateStagingOwnerTest {
    @Test
    void relayedActorUsesTheAcceptedJournalLaneAndPreservesTheOperation() {
        var backend = new FakeBackend();
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var base = request();
        var request =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        base.spotType(),
                        base.spotStableType(),
                        base.spotId(),
                        base.objectGeneration(),
                        base.spotState(),
                        base.restoreSpotSnapshot(),
                        base.timerEnvelope(),
                        base.actors(),
                        Map.of());
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        WireRecord frozen =
                ZLinkAcceptedJournalTestRecords.actor(
                        "actor-a",
                        41,
                        "RoomView",
                        Map.of("trace-id", "lane-probe"),
                        new byte[] {3});
        byte[] original = frozen.payload().clone();
        var expected = ZLinkActorAcceptedJournal.decode(frozen);
        List<String> calls = new ArrayList<>();
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        record -> {
                            throw new AssertionError("unexpected Spot dispatch");
                        },
                        record -> {
                            assertEquals(expected.actorId(), record.actorId());
                            assertEquals(expected.header(), record.header());
                            assertEquals(expected.operationHigh(), record.operationHigh());
                            assertEquals(expected.operationLow(), record.operationLow());
                            assertEquals(expected.replyRouteId(), record.replyRouteId());
                            assertEquals(expected.sourceSessionRid(), record.sourceSessionRid());
                            assertEquals(
                                    expected.sourceBindingGeneration(),
                                    record.sourceBindingGeneration());
                            assertEquals(
                                    expected.sourceSessionSequence(),
                                    record.sourceSessionSequence());
                            assertArrayEquals(expected.payload(), record.payload());
                            calls.add("dispatch");
                            return CompletableFuture.completedFuture(Optional.of(new byte[] {9}));
                        },
                        new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                            @Override
                            public CompletionStage<Void> completeSpot(
                                    ZLinkSpotAcceptedJournal.Record record,
                                    long sequence,
                                    List<byte[]> reply,
                                    Throwable failure) {
                                throw new AssertionError("unexpected Spot reply");
                            }

                            @Override
                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record record,
                                    long sequence,
                                    Optional<byte[]> reply,
                                    Throwable failure) {
                                assertEquals(1, sequence);
                                assertEquals(41L, record.replyRouteId().orElseThrow());
                                assertArrayEquals(new byte[] {9}, reply.orElseThrow());
                                calls.add("reply");
                                return CompletableFuture.completedFuture(null);
                            }
                        });
        owner.stageRelayedRecord(staged, "actor-a", true, frozen).toCompletableFuture().join();

        owner.publishAndReplay(staged, request, replayer).toCompletableFuture().join();

        assertEquals(List.of("dispatch", "reply"), calls);
        assertArrayEquals(original, frozen.payload());
        assertTrue(staged.pendingDrainWork().isEmpty());
    }

    @Test
    void temporaryActorWhoseIdIsSpotStillUsesActorDispatch() {
        var backend = new FakeBackend();
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var base = request();
        var request =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        base.spotType(),
                        base.spotStableType(),
                        base.spotId(),
                        base.objectGeneration(),
                        base.spotState(),
                        base.restoreSpotSnapshot(),
                        base.timerEnvelope(),
                        List.of(actor("spot")),
                        Map.of());
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        WireRecord frozen =
                ZLinkAcceptedJournalTestRecords.actor(
                        "spot", 41, "RoomView", Map.of(), new byte[] {3});
        assertTrue(
                owner.acceptActorIngress(staged, "spot", frozen, null, failure -> fail(failure)));

        owner.publishAndReplay(
                        staged,
                        request,
                        (lane, record) -> {
                            throw new AssertionError("unexpected saved work");
                        })
                .toCompletableFuture()
                .join();

        assertEquals(1, backend.operations.stream().filter("replay:actor:spot"::equals).count());
        assertTrue(staged.pendingDrainWork().isEmpty());
    }

    @Test
    void successfulDiscardCompletesHeldIngressObligations() {
        var owner = new ZLinkUserSpotAggregateStagingOwner(new FakeBackend());
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        assertTrue(
                owner.acceptSpotIngress(
                        staged,
                        ZLinkAcceptedJournalTestRecords.spot(
                                "room-a", "room-a", 0, "spot.send", Map.of(), new byte[] {1}),
                        null,
                        ignored -> {}));
        owner.stageRelayedRecord(
                        staged,
                        "room-a",
                        false,
                        ZLinkCanonicalRelocationProtocolTest.opaqueJournal(new byte[] {2}))
                .toCompletableFuture()
                .join();
        var pending = staged.pendingDrainWork();
        assertEquals(2, pending.size());
        assertThrows(UnsupportedOperationException.class, pending::clear);

        owner.discard(staged).toCompletableFuture().join();
        assertTrue(staged.pendingDrainWork().isEmpty());
        assertEquals(2, pending.size(), "the earlier drain snapshot must remain unchanged");
    }

    @Test
    void failedDiscardPreservesFailureAndNamedIngress() {
        FakeBackend backend = new FakeBackend();
        var failure = new IllegalStateException("discard failed");
        backend.discardActorResult = CompletableFuture.failedFuture(failure);
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        assertTrue(
                owner.acceptSpotIngress(
                        staged,
                        ZLinkAcceptedJournalTestRecords.spot(
                                "room-a", "room-a", 0, "spot.send", Map.of(), new byte[] {1}),
                        null,
                        ignored -> {}));
        owner.stageRelayedRecord(
                        staged,
                        "room-a",
                        false,
                        ZLinkCanonicalRelocationProtocolTest.opaqueJournal(new byte[] {2}))
                .toCompletableFuture()
                .join();
        assertEquals(
                List.of(
                        new AsyncDrainProbe.Pending("temporary:spot:0", "aggregate staging owner"),
                        new AsyncDrainProbe.Pending("relayed:spot:0", "aggregate staging owner")),
                staged.pendingDrainWork());

        assertSame(
                failure,
                assertThrows(
                                CompletionException.class,
                                () -> owner.discard(staged).toCompletableFuture().join())
                        .getCause());
        assertEquals(2, staged.pendingDrainWork().size());
    }

    @Test
    void discardWaitsForSpotCleanupAndPreservesItsFailure() {
        FakeBackend backend = new FakeBackend();
        CompletableFuture<Void> cleanup = new CompletableFuture<>();
        backend.discardSpotResult = cleanup;
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();

        var discarded = owner.discard(staged).toCompletableFuture();
        assertTrue(backend.operations.contains("discard:spot"));
        assertFalse(discarded.isDone());
        var failure = new IllegalStateException("spot cleanup failed");
        cleanup.completeExceptionally(failure);
        assertSame(failure, assertThrows(CompletionException.class, discarded::join).getCause());
    }

    @Test
    void publicationWaitsForSpotPublicationAndPreservesItsFailure() {
        FakeBackend backend = new FakeBackend();
        CompletableFuture<Void> publication = new CompletableFuture<>();
        backend.publishSpotResult = publication;
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();

        var published =
                owner.publishAndReplay(
                                staged, (lane, record) -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();
        assertFalse(published.isDone());
        var failure = new IllegalStateException("spot publication failed");
        publication.completeExceptionally(failure);
        assertSame(failure, assertThrows(CompletionException.class, published::join).getCause());
    }

    @Test
    void spotPublishFailureUnregistersRealActorAndAllowsSameIdRegistration() {
        var destroys = new AtomicInteger();
        var registrations = new AtomicInteger();
        var node =
                (systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode)
                        java.lang.reflect.Proxy.newProxyInstance(
                                systems.zlink.framework.runtime.internal.backend
                                        .ZLinkInternalSpotNode.class
                                        .getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalSpotNode.class
                                },
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "routingId" ->
                                                    systems.zlink.contracts.core.RoutingId.from(
                                                            "target-node");
                                            case "createActor" -> {
                                                int requestIndex = arguments.length == 3 ? 2 : 1;
                                                ((systems.zlink.contracts.messaging.Message)
                                                                arguments[requestIndex])
                                                        .close();
                                                yield new systems.zlink.framework.runtime.internal
                                                        .backend.ZLinkBackendActorRef(
                                                        systems.zlink.contracts.core.RoutingId.from(
                                                                "target-node"),
                                                        (String) arguments[0],
                                                        7);
                                            }
                                            case "registerTransferredActor" -> {
                                                registrations.incrementAndGet();
                                                yield null;
                                            }
                                            case "localAuthorityLeaseGeneration" -> 1L;
                                            case "destroyActor" -> {
                                                destroys.incrementAndGet();
                                                yield CompletableFuture.completedFuture(null);
                                            }
                                            case "retireDepartedActor" ->
                                                    CompletableFuture.completedFuture(null);
                                            case "boundSessionRoute" -> Optional.empty();
                                            case "close" -> null;
                                            default -> {
                                                Class<?> returnType = method.getReturnType();
                                                yield !returnType.isPrimitive()
                                                        ? null
                                                        : returnType == boolean.class
                                                                ? false
                                                                : returnType == long.class ? 0L : 0;
                                            }
                                        });
        var actors =
                new systems.zlink.framework.runtime.actors.ZLinkActorRuntime(
                        node,
                        Map.of("player", TestActorFactory.class),
                        java.time.Duration.ofSeconds(5),
                        new systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer());
        actors.setMeshName("mesh");
        var spotPublishFailure = new IllegalStateException("spot publication failed");
        var failSpotPublish = new java.util.concurrent.atomic.AtomicBoolean(true);
        var backend =
                new ZLinkUserSpotAggregateStagingOwner.StagingBackend() {
                    @Override
                    public CompletionStage<PreparedSpot> prepareSpot(
                            ZLinkUserSpotAggregateStagingOwner.Request request) {
                        return CompletableFuture.completedFuture(new TestPreparedSpot("spot"));
                    }

                    @Override
                    public CompletionStage<Void> restoreSpot(
                            PreparedSpot spot,
                            ZLinkUserSpotAggregateStagingOwner.Request request,
                            ZLinkRelocationCancellation cancellation) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Object> prepareActor(
                            ZLinkUserSpotAggregateStagingOwner.ActorParticipant participant,
                            ZLinkRelocationCancellation cancellation) {
                        return actors.prepareRelocatedActor(
                                        participant.preparedActorRef().nodeRid().toString(),
                                        participant.actorId(),
                                        participant.actorType(),
                                        participant.state(),
                                        participant.restoreSnapshot(),
                                        null,
                                        cancellation,
                                        participant.preparedActorRef())
                                .thenApply(value -> value);
                    }

                    @Override
                    public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
                        return actors.prepareTransferredActorDispatch(
                                (systems.zlink.framework.runtime.actors.ZLinkActorRuntime
                                                .PreparedTransferredActor)
                                        actor);
                    }

                    @Override
                    public CompletionStage<Void> enqueueIngress(
                            PreparedSpot spot,
                            List<QueuedTurn> dispatches,
                            String laneId,
                            Supplier<WireRecord> record,
                            long recordSizeHint,
                            Supplier<CompletionStage<Void>> turn,
                            CompletableFuture<Void> admission) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Void> publishActor(
                            PreparedSpot spot,
                            Object value,
                            String targetSpotId,
                            Long targetOwnerGeneration) {
                        var prepared =
                                (systems.zlink.framework.runtime.actors.ZLinkActorRuntime
                                                .PreparedTransferredActor)
                                        value;
                        var nodeRid = systems.zlink.contracts.core.RoutingId.from("target-node");
                        var codec =
                                new systems.zlink.framework.runtime.locations
                                        .ZLinkActorAuthorityPayloadCodec();
                        var snapshot =
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAuthoritySnapshotFixture.authoritySnapshot(
                                        "v1",
                                        codec.encode(
                                                systems.zlink.framework.runtime.locations
                                                        .ZLinkActorAuthorityPayloadCodec.State
                                                        .READY,
                                                "player",
                                                prepared.actorId(),
                                                targetSpotId,
                                                1,
                                                1,
                                                "owner",
                                                1,
                                                "mesh",
                                                nodeRid,
                                                1),
                                        1,
                                        targetOwnerGeneration,
                                        "owner",
                                        1,
                                        new systems.zlink.framework.runtime.internal.locations
                                                .ZLinkPlacementAllocation(
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkPlacementAllocationState.ACTIVE,
                                                systems.zlink.framework.locations
                                                        .ZLinkPlacementObjectKind.ACTOR,
                                                "player",
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkMeshNodeDescriptorKey(
                                                        "mesh", nodeRid),
                                                1,
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkPlacementCapacityBundle.actor(1)),
                                        java.time.Instant.now());
                        prepared.setCommittedAuthority(snapshot);
                        return actors.publishPreparedTransferredActor(
                                        prepared, targetSpotId, targetOwnerGeneration, null)
                                .thenApply(ignored -> null);
                    }

                    @Override
                    public CompletionStage<Void> publishSpot(PreparedSpot spot) {
                        return failSpotPublish.get()
                                ? CompletableFuture.failedFuture(spotPublishFailure)
                                : CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void completeActor(Object value) {
                        actors.completePreparedTransferredActor(
                                (systems.zlink.framework.runtime.actors.ZLinkActorRuntime
                                                .PreparedTransferredActor)
                                        value);
                    }

                    @Override
                    public void publishTimers(PreparedSpot spot) {}

                    @Override
                    public CompletionStage<Void> discardActor(Object value) {
                        return actors.discardPreparedTransferredActor(
                                (systems.zlink.framework.runtime.actors.ZLinkActorRuntime
                                                .PreparedTransferredActor)
                                        value);
                    }

                    @Override
                    public CompletionStage<Void> discardSpot(PreparedSpot spot) {
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var base = request();
        var request =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        base.spotType(),
                        base.spotStableType(),
                        base.spotId(),
                        base.objectGeneration(),
                        base.spotState(),
                        false,
                        base.timerEnvelope(),
                        List.of(
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        "actor-a",
                                        "player",
                                        new byte[] {4},
                                        false,
                                        new systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendActorRef(
                                                systems.zlink.contracts.core.RoutingId.from(
                                                        "target-node"),
                                                "actor-a",
                                                7)),
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        "actor-b",
                                        "player",
                                        new byte[] {4},
                                        false,
                                        new systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendActorRef(
                                                systems.zlink.contracts.core.RoutingId.from(
                                                        "target-node"),
                                                "actor-b",
                                                7))),
                        base.acceptedJournal());
        try (var locationFixture =
                new systems.zlink.framework.runtime.locations.ZLinkLocationStoreOutageTest.Fixture(
                        false)) {
            var lifecycle =
                    new systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle(
                            locationFixture.runtime);
            actors.setLocationLifecycle(lifecycle);

            var staged = owner.stage(request, () -> false).toCompletableFuture().join();
            var backlog =
                    owner.closeDurableBacklog(
                                    staged,
                                    request,
                                    (lane, record) -> CompletableFuture.completedFuture(null))
                            .toCompletableFuture()
                            .join();
            var publishFailure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    owner.publishHidden(
                                                    backlog, Map.of("actor-a", 11L, "actor-b", 12L))
                                            .toCompletableFuture()
                                            .join());
            assertSame(spotPublishFailure, publishFailure.getCause());
            assertTrue(actors.localActor("actor-a").isPresent());
            assertTrue(actors.localActor("actor-b").isPresent());

            owner.discard(staged).toCompletableFuture().join();

            assertTrue(actors.localActor("actor-a").isEmpty());
            assertTrue(actors.localActor("actor-b").isEmpty());
            assertEquals(2, destroys.get());
            var locationFailure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    lifecycle
                                            .notifyActorJoinedSpot(
                                                    "player", "actor-a", "mesh", "room-a")
                                            .toCompletableFuture()
                                            .join());
            assertTrue(
                    locationFailure.getCause() instanceof IllegalStateException
                            && locationFailure
                                    .getCause()
                                    .getMessage()
                                    .contains("Actor reference is unavailable"),
                    () -> "expected abandoned actor location, got " + locationFailure.getCause());

            failSpotPublish.set(false);
            var retryStaged = owner.stage(request, () -> false).toCompletableFuture().join();
            var retryBacklog =
                    owner.closeDurableBacklog(
                                    retryStaged,
                                    request,
                                    (lane, record) -> CompletableFuture.completedFuture(null))
                            .toCompletableFuture()
                            .join();
            owner.publishHidden(retryBacklog, Map.of("actor-a", 13L, "actor-b", 14L))
                    .toCompletableFuture()
                    .join();
            assertTrue(actors.localActor("actor-a").isPresent());
            assertTrue(actors.localActor("actor-b").isPresent());
            assertEquals(4, registrations.get());
        } finally {
            actors.closeAsync().toCompletableFuture().join();
        }
    }

    @Test
    void failedBacklogReplayDoesNotWithholdLaterAcceptedRecord() {
        FakeBackend backend = new FakeBackend();
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var request = request();
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        List<Long> submitted = new ArrayList<>();
        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request,
                                (lane, record) -> {
                                    submitted.add(record.sequence());
                                    return record.sequence() == 1
                                            ? CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "first replay failed"))
                                            : CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of("actor-a", 11L, "actor-b", 12L));
        owner.drainDurableBacklog(backlog).toCompletableFuture().join();
        owner.openAdmission(staged).toCompletableFuture().join();
        assertEquals(List.of(1L, 2L, 3L), submitted);
    }

    private static void assertNoTimerPublication(FakeBackend backend) {
        assertTrue(
                backend.operations.stream()
                        .noneMatch(operation -> operation.startsWith("timers:publish")));
    }

    @Test
    void leaseEndsWhileSpotResumeIsPending() {
        var backend = new FakeBackend();
        var resume = new CompletableFuture<Void>();
        backend.resumeResult = resume;
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var request = request();
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request,
                                (lane, record) -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of()).toCompletableFuture().join();
        owner.drainDurableBacklog(backlog).toCompletableFuture().join();
        var owned = new AtomicBoolean(true);
        Runnable requireLease =
                () -> {
                    if (!owned.get()) throw new CancellationException();
                };
        var opening = owner.openAdmission(staged, requireLease).toCompletableFuture();
        assertFalse(opening.isDone());
        assertNoTimerPublication(backend);
        owned.set(false);
        resume.complete(null);
        var failure = assertThrows(CompletionException.class, opening::join);
        assertInstanceOf(CancellationException.class, failure.getCause());
        assertNoTimerPublication(backend);
        assertTrue(backend.operations.stream().noneMatch(event -> event.startsWith("complete:")));
    }

    @Test
    void failedSpotResumeKeepsActorMoveCompletionClosed() {
        var backend = new FakeBackend();
        var failure = new IllegalStateException("Spot resume failed");
        backend.resumeResult = CompletableFuture.failedFuture(failure);
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var request = request();
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        var handled = new java.util.concurrent.atomic.AtomicInteger();
        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request,
                                (lane, record) -> {
                                    handled.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of()).toCompletableFuture().join();
        owner.drainDurableBacklog(backlog).toCompletableFuture().join();
        var opening = owner.openAdmission(staged).toCompletableFuture();
        assertSame(failure, assertThrows(CompletionException.class, opening::join).getCause());
        assertTrue(
                backend.operations.stream()
                        .noneMatch(operation -> operation.startsWith("complete:")));
        assertNoTimerPublication(backend);
        assertEquals(0, handled.get(), "resume failure must not release accepted Actor handlers");
    }

    @Test
    void backendFailureBeforeQueueAdmissionSettlesPublicationAndIngress() {
        var backend = new FakeBackend();
        var rejected = new IllegalStateException("queue target unavailable");
        backend.enqueueFailure = CompletableFuture.failedFuture(rejected);
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var request = request();
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        var observed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        owner.acceptSpotIngress(
                staged,
                ZLinkAcceptedJournalTestRecords.spot(
                        "room-a", "room-a", 0, "spot.send", Map.of(), new byte[] {1}),
                null,
                observed::set);
        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request,
                                (lane, record) -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of()).toCompletableFuture().join();
        var adopted = owner.drainDurableBacklog(backlog).toCompletableFuture();
        assertTrue(adopted.isCompletedExceptionally());
        assertSame(rejected, assertThrows(CompletionException.class, adopted::join).getCause());
        assertSame(rejected, observed.get());
    }

    @Test
    void failedPreparationRetainsFrozenBacklog() throws Exception {
        var rejected = new IllegalStateException("prepared incarnation unavailable");
        FakeBackend backend = new FakeBackend();
        backend.preparationFailure = rejected;
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var request = request();
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        var observed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        owner.acceptSpotIngress(
                staged,
                ZLinkAcceptedJournalTestRecords.spot(
                        "room-a", "room-a", 0, "spot.send", Map.of(), new byte[] {1}),
                null,
                observed::set);
        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request,
                                (lane, record) -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of()).toCompletableFuture().join();
        var adopted = owner.drainDurableBacklog(backlog).toCompletableFuture();
        assertSame(rejected, assertThrows(CompletionException.class, adopted::join).getCause());
        assertNull(observed.get());
        assertSame(
                backlog,
                staged.durableBacklog,
                "unadopted frozen payload must retain its existing backlog owner");
    }

    @Test
    void rejectedBacklogAdmissionFailsItsIngressAndStillSubmitsTheNext() {
        FakeBackend backend = new FakeBackend();
        backend.rejectAdmissionAt = 4;
        backend.allowSpotReplay = true;
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var request = request();
        var staged = owner.stage(request, () -> false).toCompletableFuture().join();
        AtomicInteger rejected = new AtomicInteger();
        WireRecord accepted =
                ZLinkAcceptedJournalTestRecords.spot(
                        "room-a", "room-a", 0, "spot.send", Map.of(), new byte[] {1});
        assertTrue(
                owner.acceptSpotIngress(
                        staged, accepted, null, ignored -> rejected.incrementAndGet()));
        assertTrue(
                owner.acceptSpotIngress(
                        staged, accepted, null, ignored -> fail("later replay must succeed")));
        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request,
                                (lane, record) -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of());
        assertThrows(
                CompletionException.class,
                () -> owner.drainDurableBacklog(backlog).toCompletableFuture().join());
        owner.openAdmission(staged).toCompletableFuture().join();
        assertEquals(1, rejected.get());
        assertEquals(1, backend.operations.stream().filter("replay:spot"::equals).count());
    }

    @Test
    void noParticipantIsVisibleBeforeAggregatePublish() {
        FakeBackend backend = new FakeBackend();
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);

        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();

        assertTrue(backend.live.isEmpty());
        assertEquals(
                List.of(
                        "prepare:spot",
                        "restore:spot",
                        "prepare:actor-a",
                        "prepare:actor-b",
                        "ingress-sealed"),
                backend.operations);

        owner.publishAndReplay(
                        staged,
                        (lane, record) -> {
                            assertEquals(List.of("actor-a", "actor-b", "spot"), backend.live);
                            backend.operations.add("replay:" + lane + ":" + record.sequence());
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();

        assertEquals(List.of("actor-a", "actor-b", "spot"), backend.live);
        assertEquals("complete:actor-b", backend.operations.getLast());
        assertTrue(
                backend.operations.indexOf("complete:actor-a")
                        > backend.operations.indexOf("replay:actor:actor-a:3"));
        assertEquals(1, backend.operations.stream().filter("relocation-ready"::equals).count());
        assertTrue(
                backend.operations.indexOf("relocation-ready")
                        < backend.operations.indexOf("publish:spot"));
        assertTrue(
                backend.operations.indexOf("ingress-sealed")
                        < backend.operations.indexOf("relocation-ready"));
        for (String actor : List.of("actor-a", "actor-b")) {
            int published = backend.operations.indexOf("timers:publish:" + actor);
            assertTrue(published >= 0 && published < backend.operations.indexOf("timers:publish"));
        }
        assertTrue(
                backend.operations.indexOf("timers:publish")
                        < backend.operations.indexOf("replay:spot:1"));
    }

    @Test
    void relocationTargetRestoreHoldsOneActivationAdmissionUntilCommitOrDiscard() {
        var admission = new ZLinkActivationAdmission(1);
        FakeBackend backend = new FakeBackend();
        ZLinkUserSpotAggregateStagingOwner owner =
                new ZLinkUserSpotAggregateStagingOwner(backend, admission);

        // MeshNode §5.1: the Restore holds one admission from reception to target commit.
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        assertEquals(1, admission.snapshot().active());
        CompletionException full =
                assertThrows(
                        CompletionException.class,
                        () -> owner.stage(request(), () -> false).toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, full.getCause()).kind());
        owner.publishAndReplay(staged, (lane, record) -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        assertEquals(0, admission.snapshot().active());

        // Discarding a staged Restore returns its admission.
        var discarded = owner.stage(request(), () -> false).toCompletableFuture().join();
        assertEquals(1, admission.snapshot().active());
        owner.discard(discarded).toCompletableFuture().join();
        assertEquals(0, admission.snapshot().active());

        // A failed Restore returns its admission as well.
        backend.failActor = "actor-b";
        assertThrows(
                CompletionException.class,
                () -> owner.stage(request(), () -> false).toCompletableFuture().join());
        assertEquals(0, admission.snapshot().active());
    }

    @Test
    void discardReturnsActivationAdmissionAndCleansAllParticipantsWhenDiscardFails() {
        var admission = new ZLinkActivationAdmission(1);
        var backend = new FakeBackend();
        backend.discardActorResult =
                CompletableFuture.failedFuture(
                        new IllegalStateException("injected actor discard failure"));
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend, admission);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        assertEquals(1, admission.snapshot().active());

        var failures = new ArrayList<Throwable>();
        assertTrue(
                owner.acceptSpotIngress(
                        staged,
                        ZLinkAcceptedJournalTestRecords.spot(
                                "room-a", "room-a", 1, "spot.send", Map.of(), new byte[] {1}),
                        ignored -> {},
                        failures::add));

        assertThrows(
                CompletionException.class,
                () -> owner.discard(staged).toCompletableFuture().join());
        assertEquals(0, admission.snapshot().active());
        assertEquals(1, failures.size());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                failures.getFirst())
                        .kind());
        assertTrue(backend.operations.contains("discard:actor-a"));
        assertTrue(backend.operations.contains("discard:actor-b"));
        assertTrue(backend.operations.contains("discard:spot"));
    }

    /** Host relocation §7: a relocating host takes no inbound Spot and waits for a staged one. */
    @Test
    void hostRelocationRefusesANewInboundSpotAndWaitsForTheStagedOne() {
        var admission = new ZLinkActivationAdmission(8);
        var backend = new FakeBackend();
        var owner = new ZLinkUserSpotAggregateStagingOwner(backend, admission);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        var settled = admission.beginRelocation().toCompletableFuture();
        var operations = List.copyOf(backend.operations);

        var refused =
                assertThrows(
                        CompletionException.class,
                        () -> owner.stage(request(), () -> false).toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, refused.getCause()).kind());
        assertEquals(operations, backend.operations);
        assertFalse(settled.isDone(), "the staged Spot is not published yet");
        owner.publishAndReplay(staged, (lane, record) -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
        assertTrue(settled.isDone());
    }

    @Test
    void partialActorRestoreFailureDiscardsAllStagingWithoutPublication() {
        FakeBackend backend = new FakeBackend();
        backend.failActor = "actor-b";
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);

        assertThrows(
                CompletionException.class,
                () -> owner.stage(request(), () -> false).toCompletableFuture().join());

        assertTrue(backend.live.isEmpty());
        assertTrue(backend.operations.contains("discard:actor-a"));
        assertEquals("discard:spot", backend.operations.getLast());
    }

    @Test
    void abortNotifiesEveryHeldTargetIngressBeforeDiscardingStaging() {
        FakeBackend backend = new FakeBackend();
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        AtomicInteger failures = new AtomicInteger();
        assertTrue(
                owner.acceptSpotIngress(
                        staged,
                        ZLinkCanonicalRelocationProtocolTest.opaqueJournal(new byte[] {1}),
                        null,
                        ignored -> failures.incrementAndGet()));
        assertTrue(
                owner.acceptActorIngress(
                        staged,
                        "actor-a",
                        ZLinkCanonicalRelocationProtocolTest.opaqueJournal(new byte[] {2}),
                        null,
                        ignored -> failures.incrementAndGet()));

        owner.discard(staged).toCompletableFuture().join();

        assertEquals(2, failures.get());
        assertTrue(backend.live.isEmpty());
        assertEquals("discard:spot", backend.operations.getLast());
    }

    @Test
    void finalRootMustPreserveTheInitialFactoryAndRestoreState() {
        FakeBackend backend = new FakeBackend();
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();
        var changed =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        "room-a",
                        7,
                        new byte[] {99},
                        true,
                        new byte[] {8},
                        List.of(actor("actor-a"), actor("actor-b")),
                        request().acceptedJournal());

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        owner.publishAndReplay(
                                staged,
                                changed,
                                (lane, record) -> CompletableFuture.completedFuture(null)));
        assertTrue(backend.live.isEmpty());
    }

    @Test
    void actorTimersAreStagedBeforeAggregatePublication() {
        FakeBackend backend = new FakeBackend();
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        byte[] timerEnvelope =
                ZLinkSpotTimerRelocationEnvelope.encodeCanonical(
                        List.of(
                                new ZLinkSpotTimerRelocationEnvelope.CanonicalTimer(
                                        "actor-heartbeat",
                                        TestSpot.class.getName(),
                                        1000,
                                        ServiceWireV1.TimerOverrunPolicyKind
                                                .TIMER_OVERRUN_POLICY_KIND_SKIP_LATE_TICKS,
                                        1,
                                        true,
                                        2,
                                        3,
                                        4,
                                        null)));
        var base = request();
        var timed =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        base.spotType(),
                        base.spotStableType(),
                        base.spotId(),
                        base.objectGeneration(),
                        base.spotState(),
                        base.restoreSpotSnapshot(),
                        base.timerEnvelope(),
                        List.of(
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        "actor-a",
                                        "player",
                                        new byte[] {4},
                                        true,
                                        null,
                                        timerEnvelope),
                                actor("actor-b")),
                        base.acceptedJournal());

        owner.stage(timed, () -> false).toCompletableFuture().join();

        assertTrue(
                backend.operations.indexOf("timers:stage:actor-a")
                        > backend.operations.indexOf("prepare:actor-a"));
        assertTrue(
                backend.operations.indexOf("timers:stage:actor-a")
                        < backend.operations.indexOf("prepare:actor-b"));
    }

    @Test
    void targetPublicationInstallsActorRouteFence() {
        FakeBackend backend = new FakeBackend();
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);
        var staged = owner.stage(request(), () -> false).toCompletableFuture().join();

        var backlog =
                owner.closeDurableBacklog(
                                staged,
                                request(),
                                (lane, record) -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join();
        owner.publishHidden(backlog, Map.of("actor-a", 11L, "actor-b", 12L));
        owner.drainDurableBacklog(backlog).toCompletableFuture().join();
        owner.openAdmission(staged).toCompletableFuture().join();

        assertTrue(backend.operations.contains("publish-target:actor-a:room-a:11"));
        assertTrue(backend.operations.contains("publish-target:actor-b:room-a:12"));
    }

    @Test
    void restoreFailureNeverRetriesAndIsAnExplicitRelocationInternalFailure() {
        RetryBackend backend = new RetryBackend();
        backend.restoreSpotFailuresRemaining = 1;
        ZLinkUserSpotAggregateStagingOwner owner = new ZLinkUserSpotAggregateStagingOwner(backend);

        CompletionException outcome =
                assertThrows(
                        CompletionException.class,
                        () -> owner.stage(request(), () -> false).toCompletableFuture().join());

        assertEquals(1, backend.restoreSpotCalls, "a restore failure must not retry");
        assertEquals(1, backend.preparedSpotInstances.size());
        assertEquals(1, backend.discardedSpotInstances.size());
        var cause =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        outcome.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                cause.kind(),
                "Capture/factory/restore/staging failing internally (spec 15 "
                        + "failure table) is InternalFailure, not DataLost, which "
                        + "stays reserved for chunk-assembly/checksum verification "
                        + "failures");
    }

    private static ZLinkUserSpotAggregateStagingOwner.Request request() {
        LinkedHashMap<String, List<ZLinkQueuedWireRecord>> journal = new LinkedHashMap<>();
        journal.put(
                "spot",
                List.of(
                        new ZLinkQueuedWireRecord(
                                1,
                                ZLinkCanonicalRelocationProtocolTest.opaqueJournal(new byte[] {1})),
                        new ZLinkQueuedWireRecord(
                                2,
                                ZLinkCanonicalRelocationProtocolTest.opaqueJournal(
                                        new byte[] {2}))));
        journal.put(
                "actor:actor-a",
                List.of(
                        new ZLinkQueuedWireRecord(
                                3,
                                ZLinkCanonicalRelocationProtocolTest.opaqueJournal(
                                        new byte[] {3}))));
        return new ZLinkUserSpotAggregateStagingOwner.Request(
                TestSpot.class,
                "room",
                "room-a",
                7,
                new byte[] {9},
                true,
                new byte[] {8},
                List.of(actor("actor-a"), actor("actor-b")),
                journal);
    }

    private static ZLinkUserSpotAggregateStagingOwner.ActorParticipant actor(String id) {
        return new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                id, "player", new byte[] {4}, true, null);
    }

    private static final class FakeBackend
            implements ZLinkUserSpotAggregateStagingOwner.StagingBackend {
        private Throwable preparationFailure;
        private final List<String> operations = new ArrayList<>();
        private final List<String> live = new ArrayList<>();
        private String failActor;
        private int admissionCount;
        private CompletionStage<Void> enqueueFailure;
        private CompletionStage<Void> resumeResult = CompletableFuture.completedFuture(null);
        private int rejectAdmissionAt;
        private boolean allowSpotReplay;
        private CompletionStage<Void> discardActorResult = CompletableFuture.completedFuture(null);
        private CompletionStage<Void> discardSpotResult = CompletableFuture.completedFuture(null);
        private CompletionStage<Void> publishSpotResult = CompletableFuture.completedFuture(null);

        private final CompletableFuture<Void> moving = new CompletableFuture<>();
        private final ZLinkManualExecutor executor = new ZLinkManualExecutor();
        private final ZLinkSerialExecutionQueue fifo =
                new ZLinkSerialExecutionQueue(
                        executor,
                        systems.zlink.framework.execution.ZLinkExecutionLanePolicy.generic());

        {
            fifo.enqueueLifecycleBarrier(() -> moving);
        }

        @Override
        public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
            if (preparationFailure != null)
                return CompletableFuture.failedFuture(preparationFailure);
            return CompletableFuture.completedFuture(
                    executor.actorDispatch((String) actor, actor, moving));
        }

        @Override
        public CompletionStage<Void> enqueueIngress(
                PreparedSpot preparedSpot,
                List<QueuedTurn> dispatches,
                String laneId,
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> turn,
                CompletableFuture<Void> admission) {
            if (enqueueFailure != null) return enqueueFailure;
            if (++admissionCount == rejectAdmissionAt)
                throw new IllegalStateException("backlog admission rejected");
            if (laneId.startsWith("actor:")) {
                var dispatch =
                        dispatches.stream()
                                .filter(
                                        turnHandle ->
                                                turnHandle
                                                        .actorId()
                                                        .equals(
                                                                laneId.substring(
                                                                        "actor:".length())))
                                .findFirst()
                                .orElseThrow();
                return dispatch.target()
                        .executeActorLazyRecord(
                                dispatch.activation(),
                                record,
                                recordSizeHint,
                                turn,
                                () -> {},
                                admission);
            }
            return ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                    fifo, record, recordSizeHint, turn, () -> {}, admission);
        }

        @Override
        public CompletionStage<Void> resumeIngress(
                PreparedSpot preparedSpot, IngressHold hold, Runnable beforeDispatch) {
            return resumeResult.thenRun(
                    () -> {
                        beforeDispatch.run();
                        moving.complete(null);
                        executor.drain();
                    });
        }

        @Override
        public CompletionStage<List<byte[]>> replaySpot(
                PreparedSpot preparedSpot, ZLinkSpotAcceptedJournal.Record record) {
            if (!allowSpotReplay) {
                return ZLinkUserSpotAggregateStagingOwner.StagingBackend.super.replaySpot(
                        preparedSpot, record);
            }
            operations.add("replay:spot");
            return CompletableFuture.completedFuture(List.of());
        }

        @Override
        public CompletionStage<Optional<byte[]>> replayActor(
                PreparedSpot preparedSpot,
                Object preparedActor,
                ZLinkActorAcceptedJournal.Record record) {
            assertEquals(preparedActor, record.actorId());
            assertArrayEquals(new byte[] {3}, record.payload());
            operations.add("replay:actor:" + record.actorId());
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletionStage<PreparedSpot> prepareSpot(
                ZLinkUserSpotAggregateStagingOwner.Request request) {
            operations.add("prepare:spot");
            return CompletableFuture.completedFuture(new TestPreparedSpot("spot"));
        }

        @Override
        public CompletionStage<Void> restoreSpot(
                PreparedSpot preparedSpot,
                ZLinkUserSpotAggregateStagingOwner.Request request,
                ZLinkRelocationCancellation cancellation) {
            operations.add("restore:spot");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Object> prepareActor(
                ZLinkUserSpotAggregateStagingOwner.ActorParticipant participant,
                ZLinkRelocationCancellation cancellation) {
            operations.add("prepare:" + participant.actorId());
            return participant.actorId().equals(failActor)
                    ? CompletableFuture.failedFuture(new IllegalStateException("Restore failed"))
                    : CompletableFuture.completedFuture(participant.actorId());
        }

        @Override
        public CompletionStage<Void> completeRelocationReady(PreparedSpot preparedSpot) {
            operations.add("relocation-ready");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<IngressHold> beginIngressHold(PreparedSpot preparedSpot) {
            operations.add("ingress-sealed");
            return preparedSpot.beginIngressHold();
        }

        @Override
        public CompletionStage<Void> stageActorTimers(Object preparedActor, byte[] timerEnvelope) {
            if (!ZLinkSpotTimerRelocationEnvelope.canonicalize(timerEnvelope).isEmpty()) {
                operations.add("timers:stage:" + preparedActor);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> publishSpot(PreparedSpot value) {
            live.add((String) value.surface());
            operations.add("publish:" + value.surface());

            return publishSpotResult;
        }

        @Override
        public CompletionStage<Void> publishActor(
                PreparedSpot preparedSpot,
                Object value,
                String targetSpotId,
                Long targetOwnerGeneration) {
            live.add((String) value);
            operations.add(
                    targetOwnerGeneration == null
                            ? "publish:" + value
                            : "publish-target:"
                                    + value
                                    + ":"
                                    + targetSpotId
                                    + ":"
                                    + targetOwnerGeneration);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void completeActor(Object value) {
            operations.add("complete:" + value);
        }

        @Override
        public void publishActorTimers(
                PreparedSpot spot,
                Object actor,
                ZLinkUserSpotAggregateStagingOwner.ActorParticipant participant) {
            operations.add("timers:publish:" + participant.actorId());
        }

        @Override
        public void publishTimers(PreparedSpot value) {
            operations.add("timers:publish");
        }

        @Override
        public CompletionStage<Void> discardActor(Object value) {
            operations.add("discard:" + value);
            return discardActorResult;
        }

        @Override
        public CompletionStage<Void> discardSpot(PreparedSpot value) {
            operations.add("discard:spot");

            return discardSpotResult;
        }
    }

    /**
     * Backend for the retry-once/DataLost tests (Task 2): unlike {@link FakeBackend}, {@code
     * prepareSpot} returns a fresh, distinct instance each call so a test can assert the retry
     * never reuses a partially-restored instance.
     */
    private static final class RetryBackend
            implements ZLinkUserSpotAggregateStagingOwner.StagingBackend {
        private final List<Object> preparedSpotInstances = new ArrayList<>();
        private final List<Object> discardedSpotInstances = new ArrayList<>();
        private int restoreSpotCalls;
        private int restoreSpotFailuresRemaining;

        @Override
        public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
            return CompletableFuture.failedFuture(new AssertionError("restore-only fixture"));
        }

        @Override
        public CompletionStage<Void> enqueueIngress(
                PreparedSpot spot,
                List<QueuedTurn> dispatches,
                String lane,
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> turn,
                CompletableFuture<Void> admission) {
            var failure = new AssertionError("restore-only fixture must not dispatch backlog");
            admission.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }

        @Override
        public CompletionStage<PreparedSpot> prepareSpot(
                ZLinkUserSpotAggregateStagingOwner.Request request) {
            PreparedSpot instance = new TestPreparedSpot(null);
            preparedSpotInstances.add(instance);
            return CompletableFuture.completedFuture(instance);
        }

        @Override
        public CompletionStage<Void> restoreSpot(
                PreparedSpot preparedSpot,
                ZLinkUserSpotAggregateStagingOwner.Request request,
                ZLinkRelocationCancellation cancellation) {
            restoreSpotCalls++;
            if (restoreSpotFailuresRemaining > 0) {
                restoreSpotFailuresRemaining--;
                return CompletableFuture.failedFuture(new IllegalStateException("restore failed"));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Object> prepareActor(
                ZLinkUserSpotAggregateStagingOwner.ActorParticipant participant,
                ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(participant.actorId());
        }

        @Override
        public CompletionStage<Void> publishSpot(PreparedSpot value) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> publishActor(
                PreparedSpot preparedSpot,
                Object value,
                String targetSpotId,
                Long targetOwnerGeneration) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void completeActor(Object value) {}

        @Override
        public void publishTimers(PreparedSpot value) {}

        @Override
        public CompletionStage<Void> discardActor(Object value) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> discardSpot(PreparedSpot value) {
            discardedSpotInstances.add(value);

            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TestActorFactory
            implements systems.zlink.framework.actors.ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(
                systems.zlink.framework.actors.ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new TestActor(context));
        }
    }

    private record TestActor(systems.zlink.framework.actors.ZLinkActorContext context)
            implements ZLinkActor {}

    private static final class TestSpot implements ZLinkSpot<ZLinkActor> {
        @Override
        public ZLinkSpotContext context() {
            return null;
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
}
