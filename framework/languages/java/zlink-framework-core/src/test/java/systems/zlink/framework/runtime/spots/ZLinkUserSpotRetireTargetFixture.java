package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.binding.ZLinkRelocationRawSessionFixture;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkConfirmedReplay;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.ReplyRelayAck;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.RequestSourceFence;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/** Shared staging, authority, and reply transport for target relocation tests. */
final class ZLinkUserSpotRetireTargetFixture {
    private ZLinkUserSpotRetireTargetFixture() {}

    static WireRecord acceptedSpotRequest(String spotId, int value) {
        return ZLinkAcceptedJournalTestRecords.spot(
                "source",
                spotId,
                40 + value,
                "packet-" + value,
                Map.of(),
                new byte[] {(byte) value});
    }

    static byte[] sourceAuthority(String spotId, RoutingId sourceRid) {
        return new ZLinkServiceAuthorityPayloadCodec()
                .encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        "room",
                        spotId,
                        "source-owner",
                        12,
                        "mesh",
                        sourceRid,
                        11);
    }

    static ZLinkInternalMeshNode recoveryNode(
            ZLinkServiceM6BWireCodec wire,
            List<String> operations,
            AtomicInteger relays,
            List<RoutingId> relayDestinations,
            List<RequestSourceFence> relayExpectedSources,
            List<Long> relayAttempts) {
        var relocationWire = new ZLinkServiceRelocationWireCodec();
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
                            if (method.getName().equals("requestRelocationReplyRelay")) {
                                relayDestinations.add((RoutingId) arguments[0]);
                                var expected = (RequestSourceFence) arguments[1];
                                relayExpectedSources.add(expected);
                                var reply =
                                        (ZLinkServiceRelocationWireCodec.StoredReply) arguments[2];
                                var relay = reply.relay();
                                relayAttempts.add(relay.targetAttemptGeneration());
                                int status =
                                        relays.incrementAndGet() == 1
                                                ? ReplyRelayAck.TERMINAL_RECEIVED
                                                : ReplyRelayAck.ALREADY_TERMINAL;
                                return CompletableFuture.completedFuture(
                                        new ReplyRelayAck(
                                                relay.relocation(),
                                                relay.coordinator(),
                                                relay.operation(),
                                                relay.replyRouteId(),
                                                expected,
                                                status));
                            }
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(proxy, arguments);
                            }
                            throw new UnsupportedOperationException(method.getName());
                        });
    }

    static final class AuthorityState {
        private final Map<String, ZLinkAuthoritySnapshot> rows = new ConcurrentHashMap<>();
        private ZLinkAggregatePrepareRequest prepared;
        private boolean progress;
        final AtomicInteger reads = new AtomicInteger();
        final CompletableFuture<Void> firstMarkerWrite = new CompletableFuture<>();
        final CompletableFuture<Void> firstCleanupRead = new CompletableFuture<>();
        private final AtomicInteger progressReads = new AtomicInteger();
        private final AtomicInteger leaseReads = new AtomicInteger();
        private String progressStoreVersion;
        final List<String> completionTrace = new CopyOnWriteArrayList<>();
        final Map<ZLinkStoreKey, ZLinkRelocationReplyRow> replyRows = new ConcurrentHashMap<>();
        boolean sourceExpired;
        CompletableFuture<Void> pendingWriteEntered;
        CompletableFuture<Void> pendingWriteRelease;

        ZLinkAuthoritySnapshot authority(String key) {
            return rows.get(key);
        }

        List<Integer> storeReads() {
            return List.of(reads.get(), progressReads.get(), leaseReads.get());
        }

        void seed(ZLinkAggregateRelocationCoordinator.Request request) {
            for (var participant : request.participants()) {
                byte[] payload = participant.applicationAuthorityPayload();
                var actor = new ZLinkActorAuthorityPayloadCodec().decode(payload);
                var spot = new ZLinkServiceAuthorityPayloadCodec().decode(payload);
                String owner =
                        actor.isPresent() ? actor.get().ownerId() : spot.orElseThrow().ownerId();
                long lease =
                        actor.isPresent()
                                ? actor.get().ownerLeaseGeneration()
                                : spot.orElseThrow().ownerLeaseGeneration();
                String mesh =
                        actor.isPresent() ? actor.get().meshName() : spot.orElseThrow().meshName();
                var rid = actor.isPresent() ? actor.get().nodeRid() : spot.orElseThrow().nodeRid();
                long generation =
                        actor.isPresent()
                                ? actor.get().nodeGeneration()
                                : spot.orElseThrow().nodeGeneration();
                String stableType =
                        actor.isPresent()
                                ? actor.get().stableType()
                                : spot.orElseThrow().stableType();
                rows.put(
                        participant.authorityKey(),
                        authoritySnapshot(
                                participant.expectedStoreVersion(),
                                payload,
                                participant.objectGeneration(),
                                participant.authorityOwnerGeneration(),
                                owner,
                                lease,
                                new ZLinkPlacementAllocation(
                                        ZLinkPlacementAllocationState.ACTIVE,
                                        participant.objectKind(),
                                        stableType,
                                        new ZLinkMeshNodeDescriptorKey(mesh, rid),
                                        generation,
                                        participant.objectKind() == ZLinkPlacementObjectKind.ACTOR
                                                ? ZLinkPlacementCapacityBundle.actor(1)
                                                : ZLinkPlacementCapacityBundle.spot(
                                                        participant.objectKind(), "room", 1)),
                                Instant.now()));
            }
        }

        ZLinkLocationRepository proxy() {
            return proxy((key, value) -> CompletableFuture.completedFuture(value));
        }

        ZLinkLocationRepository proxy(
                BiFunction<
                                String,
                                ZLinkAuthorityReadResult,
                                CompletionStage<ZLinkAuthorityReadResult>>
                        read) {
            return (ZLinkLocationRepository)
                    Proxy.newProxyInstance(
                            ZLinkLocationRepository.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationRepository.class},
                            (proxy, method, arguments) ->
                                    switch (method.getName()) {
                                        case "prepareAggregate" ->
                                                prepare(
                                                        (ZLinkAggregatePrepareRequest)
                                                                arguments[0]);
                                        case "normalizeCommittedMarker" -> {
                                            firstMarkerWrite.complete(null);
                                            yield CompletableFuture.completedFuture(null);
                                        }
                                        case "commitAggregate" ->
                                                commit(
                                                        (ZLinkAggregateFence) arguments[0],
                                                        (List<ZLinkRelocationReplyRow>)
                                                                arguments[1]);
                                        case "updateRelocationReply" ->
                                                updateReply((ZLinkRelocationReplyRow) arguments[0]);
                                        case "abortAggregate" ->
                                                CompletableFuture.completedFuture(
                                                        ZLinkAggregateAbortResult.ABORTED);
                                        case "read" -> {
                                            if (firstMarkerWrite.isDone()) {
                                                firstCleanupRead.complete(null);
                                            }
                                            reads.incrementAndGet();
                                            yield read.apply(
                                                    (String) arguments[0],
                                                    rows.getOrDefault((String) arguments[0], null)
                                                                    == null
                                                            ? new ZLinkAuthorityMissing(
                                                                    Instant.now())
                                                            : rows.get((String) arguments[0]));
                                        }
                                        case "compareExchange" ->
                                                compareExchange(
                                                        (String) arguments[0],
                                                        (ZLinkAuthorityExpectation) arguments[1],
                                                        (ZLinkAuthorityMutation) arguments[2]);
                                        case "readOwnerLease" -> {
                                            leaseReads.incrementAndGet();
                                            var now = Instant.now();
                                            if (sourceExpired
                                                    && "journal-owner".equals(arguments[0])) {
                                                yield CompletableFuture.completedFuture(
                                                        new ZLinkOwnerLeaseMissing());
                                            }
                                            yield CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            "journal-owner".equals(arguments[0])
                                                                    ? new ZLinkLocationOwnerToken(
                                                                            "journal-owner", 1)
                                                                    : prepared.targetOwner(),
                                                            now.plusSeconds(30),
                                                            now));
                                        }
                                        case "readAggregateProgress" -> {
                                            progressReads.incrementAndGet();
                                            yield readAggregateProgress(
                                                    (ZLinkAggregateFence) arguments[0]);
                                        }
                                        case "removeAggregateProgress" ->
                                                removeAggregateProgress(
                                                        (ZLinkAggregateFence) arguments[0],
                                                        (String) arguments[1]);
                                        default ->
                                                throw new UnsupportedOperationException(
                                                        method.getName());
                                    });
        }

        private CompletionStage<ZLinkAggregatePrepareResult> prepare(
                ZLinkAggregatePrepareRequest request) {
            prepared = request;
            return CompletableFuture.completedFuture(
                    new ZLinkAggregatePrepared(
                            new ZLinkAggregateFence(
                                    request.aggregateId(), request.aggregateGeneration())));
        }

        private CompletionStage<ZLinkAggregateCommitResult> commit(
                ZLinkAggregateFence fence, List<ZLinkRelocationReplyRow> acceptedRows) {
            if (prepared == null
                    || !prepared.aggregateId().equals(fence.aggregateId())
                    || prepared.aggregateGeneration() != fence.aggregateGeneration()) {
                return CompletableFuture.completedFuture(ZLinkAggregateCommitResult.STALE);
            }
            for (var participant : prepared.participants()) {
                boolean actor = participant.authorityKey().contains(":a:");
                rows.put(
                        participant.authorityKey(),
                        authoritySnapshot(
                                "version-2",
                                participant.authorityPayload(),
                                actor ? 4 : 3,
                                actor ? 8 : 6,
                                prepared.targetOwner().ownerId(),
                                prepared.targetOwner().leaseGeneration(),
                                new ZLinkPlacementAllocation(
                                        ZLinkPlacementAllocationState.ACTIVE,
                                        actor
                                                ? ZLinkPlacementObjectKind.ACTOR
                                                : ZLinkPlacementObjectKind.USER_SPOT,
                                        actor ? "player" : "room",
                                        prepared.targetDescriptor(),
                                        prepared.targetDescriptorLifecycleGeneration(),
                                        prepared.capacityBundle()),
                                Optional.empty(),
                                Instant.now(),
                                participant.relocation() == null
                                        ? null
                                        : participant.relocation().phase("committed"),
                                0));
            }
            progress = true;
            acceptedRows.forEach(row -> replyRows.put(row.key(), row));
            progressStoreVersion = "aggregate-commit";
            return CompletableFuture.completedFuture(ZLinkAggregateCommitResult.COMMITTED);
        }

        private CompletionStage<ZLinkRelocationReplyRow> updateReply(
                ZLinkRelocationReplyRow update) {
            if (update.state() == State.PENDING
                    && pendingWriteEntered != null
                    && pendingWriteEntered.complete(null)) {
                return pendingWriteRelease.thenApply(ignored -> applyReply(update));
            }
            return CompletableFuture.completedFuture(applyReply(update));
        }

        private ZLinkRelocationReplyRow applyReply(ZLinkRelocationReplyRow update) {
            return replyRows.compute(
                    update.key(),
                    (key, current) -> {
                        assertNotNull(current, "target commit must accept the request");
                        var now = Instant.now();
                        var next =
                                update.transition(
                                        current,
                                        now,
                                        now.plus(ZLinkRelocationReplyRow.ACTIVE_RETENTION));
                        if (next == null) return current;
                        completionTrace.add(next.terminal() ? "ack-cas" : "pending-cas");
                        return next;
                    });
        }

        private CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
                ZLinkAggregateFence fence) {
            return CompletableFuture.completedFuture(
                    !progress ? Optional.empty() : Optional.of(progressSnapshot(fence)));
        }

        private CompletionStage<Boolean> removeAggregateProgress(
                ZLinkAggregateFence fence, String expectedStoreVersion) {
            if (!progress || !progressStoreVersion.equals(expectedStoreVersion)) {
                return CompletableFuture.completedFuture(false);
            }
            progress = false;
            progressStoreVersion = null;
            return CompletableFuture.completedFuture(true);
        }

        private ZLinkAggregateProgressSnapshot progressSnapshot(ZLinkAggregateFence fence) {
            return new ZLinkAggregateProgressSnapshot(fence, progressStoreVersion, prepared);
        }

        private CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
                String key,
                ZLinkAuthorityExpectation expectation,
                ZLinkAuthorityMutation mutation) {
            ZLinkAuthoritySnapshot current = rows.get(key);
            if (!(expectation instanceof ZLinkAuthorityExpectFound found)
                    || current == null
                    || !current.storeVersion().equals(found.storeVersion())
                    || !(mutation instanceof ZLinkAuthorityPut put)) {
                return CompletableFuture.completedFuture(
                        new ZLinkAuthorityConflict(
                                current == null
                                        ? new ZLinkAuthorityMissing(Instant.now())
                                        : current));
            }
            ZLinkAuthoritySnapshot stored =
                    authoritySnapshot(
                            "cas-" + key + "-" + current.storeVersion(),
                            put.payload(),
                            current.objectGeneration(),
                            current.authorityOwnerGeneration(),
                            current.ownerId(),
                            current.ownerLeaseGeneration(),
                            current.allocation(),
                            Optional.empty(),
                            Instant.now(),
                            put.replaceRelocation() ? put.relocation() : current.relocation(),
                            0);
            rows.put(key, stored);
            if (stored.relocation() != null && stored.relocation().phase().equals("completed")) {
                completionTrace.add("completed");
            }
            return CompletableFuture.completedFuture(
                    new ZLinkAuthorityStored(
                            stored.storeVersion(),
                            stored.payload(),
                            stored.objectGeneration(),
                            stored.authorityOwnerGeneration(),
                            stored.ownerId(),
                            stored.ownerLeaseGeneration(),
                            stored.allocation(),
                            stored.storeNow()));
        }
    }

    static class FakeStagingBackend implements ZLinkUserSpotAggregateStagingOwner.StagingBackend {
        final ArrayList<String> operations = new ArrayList<>();
        final ArrayList<String> live = new ArrayList<>();
        private int replaySequence;
        CompletionStage<List<byte[]>> requestReplay;
        boolean drainActorOnComplete;
        final List<CompletableFuture<Void>> queuedTerminals = new ArrayList<>();
        boolean lifecycleOpen;
        int admittedTurns;
        private final List<Supplier<WireRecord>> queuedRecords = new ArrayList<>();
        final CompletableFuture<Void> restoreStarted = new CompletableFuture<>();
        final CompletableFuture<Void> restoreRelease = new CompletableFuture<>();
        final ZLinkActorRuntime actorRuntime;
        private final ZLinkInternalSpotNode sessionNode;
        ZLinkRelocationRawSessionFixture rawSession;

        FakeStagingBackend() {
            this(false);
        }

        FakeStagingBackend(boolean boundSessionReplay) {
            this(boundSessionReplay, ZLinkExecutionLanePolicy.generic());
        }

        FakeStagingBackend(ZLinkExecutionLanePolicy policy) {
            this(false, policy);
        }

        private FakeStagingBackend(boolean boundSessionReplay, ZLinkExecutionLanePolicy policy) {
            fifo = new ZLinkSerialExecutionQueue(executor, policy);
            fifo.enqueueLifecycleBarrier(() -> moving);
            if (!boundSessionReplay) {
                actorRuntime = null;
                sessionNode = null;
                return;
            }
            rawSession = new ZLinkRelocationRawSessionFixture();
            sessionNode = rawSession.node().spotNode();
            actorRuntime =
                    new ZLinkActorRuntime(
                            sessionNode,
                            Map.of("player", BoundActorFactory.class),
                            Map.of(),
                            Duration.ofSeconds(1),
                            Duration.ofSeconds(5),
                            new ZLinkLocationOptions(),
                            new ZLinkJsonMessageSerializer(),
                            ZLinkHandlerActivator.reflection(),
                            ZLinkStreamCodec.JSON,
                            null,
                            executor);
            sessionNode.setRemoteSessionBindingOwner(
                    new ZLinkInternalSpotNode.RemoteSessionBindingOwner() {
                        @Override
                        public CompletionStage<Boolean> apply(
                                ZLinkInternalSpotNode ownerNode,
                                ZLinkBackendActorRef actor,
                                Function<
                                                ZLinkInternalSpotNode
                                                        .RemoteSessionBindingTransition,
                                                CompletionStage<Boolean>>
                                        transition) {
                            return actorRuntime.applyRemoteSessionBindingAsync(
                                    ownerNode, actor, transition);
                        }

                        @Override
                        public CompletionStage<Boolean> restoreRelocated(
                                ZLinkInternalSpotNode ownerNode,
                                ZLinkBackendActorRef actor,
                                Function<
                                                ZLinkInternalSpotNode
                                                        .RemoteSessionBindingTransition,
                                                CompletionStage<Boolean>>
                                        transition) {
                            return actorRuntime.restoreRelocatedRemoteSessionBindingAsync(
                                    ownerNode, actor, transition);
                        }
                    });
        }

        ZLinkMovingSessions movingSessions(ZLinkSpotRetireControl.StageRequest request) {
            return new ZLinkMovingSessions(sessionNode, request) {
                @Override
                CompletionStage<Void> install(Map<String, Long> generations) {
                    assertEquals(List.of("actor-a", "spot"), live);
                    assertFalse(lifecycleOpen, "binding must be restored before admission opens");
                    restoreStarted.complete(null);
                    return restoreRelease.thenCompose(ignored -> super.install(generations));
                }
            };
        }

        @Override
        public CompletionStage<Optional<byte[]>> replayActor(
                PreparedSpot spot, Object prepared, ZLinkActorAcceptedJournal.Record record) {
            assertTrue(lifecycleOpen);
            var actor = ((ZLinkActorRuntime.PreparedTransferredActor) prepared).actor();
            operations.add("actor-push");
            return actor.context()
                    .boundSession()
                    .send(new BoundPush("first-replay"))
                    .submit()
                    .thenApply(ignored -> Optional.empty());
        }

        private int activeSpotTurns;
        int maxActiveSpotTurns;

        @Override
        public CompletionStage<PreparedSpot> prepareSpot(
                ZLinkUserSpotAggregateStagingOwner.Request request) {
            operations.add("prepare");
            return CompletableFuture.completedFuture(new TestPreparedSpot("spot"));
        }

        @Override
        public CompletionStage<Void> restoreSpot(
                PreparedSpot prepared,
                ZLinkUserSpotAggregateStagingOwner.Request request,
                ZLinkRelocationCancellation cancellation) {
            operations.add("restore");
            return CompletableFuture.completedFuture(null);
        }

        private final CompletableFuture<Void> moving = new CompletableFuture<>();
        final ZLinkManualExecutor executor = new ZLinkManualExecutor();
        private final ZLinkSerialExecutionQueue fifo;

        @Override
        public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
            if (actorRuntime != null)
                return actorRuntime.prepareTransferredActorDispatch(
                        (ZLinkActorRuntime.PreparedTransferredActor) actor);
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
            admittedTurns++;
            queuedRecords.add(record);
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
                if (actorRuntime != null) {
                    var terminal =
                            actorRuntime.submitActorDispatchLazyRecord(
                                    dispatch, record, recordSizeHint, turn, () -> {}, admission);
                    queuedTerminals.add(terminal.toCompletableFuture());
                    return terminal;
                }
                return dispatch.target()
                        .executeActorLazyRecord(
                                dispatch.activation(),
                                record,
                                recordSizeHint,
                                turn,
                                () -> {},
                                admission);
            }
            var terminal =
                    ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                            fifo,
                            record,
                            recordSizeHint,
                            ZLinkConfirmedReplay.wrap(
                                    turn,
                                    next ->
                                            () -> {
                                                activeSpotTurns++;
                                                maxActiveSpotTurns =
                                                        Math.max(
                                                                maxActiveSpotTurns,
                                                                activeSpotTurns);
                                                return next.get()
                                                        .whenComplete(
                                                                (ignored, failure) ->
                                                                        activeSpotTurns--);
                                            }),
                            () -> {},
                            admission);
            queuedTerminals.add(terminal.toCompletableFuture());
            return terminal;
        }

        @Override
        public CompletionStage<Void> resumeIngress(
                PreparedSpot preparedSpot,
                ZLinkUserSpotAggregateStagingOwner.IngressHold hold,
                Runnable beforeDispatch) {
            beforeDispatch.run();
            moving.complete(null);
            drainIngress();
            return CompletableFuture.completedFuture(null);
        }

        /** The owner generation that each queued Spot or Actor request names. */
        List<Long> queuedOwnerGenerations() {
            return queuedRecords.stream()
                    .map(
                            record -> {
                                var body = record.get().header().getBody();
                                return body.hasCase6()
                                        ? body.getCase6()
                                                .getTargetSpot()
                                                .getExpectedAuthorityOwnerGeneration()
                                        : body.getCase10()
                                                .getTargetActor()
                                                .getExpectedAuthorityOwnerGeneration();
                            })
                    .toList();
        }

        void drainIngress() {
            executor.drain();
        }

        @Override
        public CompletionStage<Object> prepareActor(
                ZLinkUserSpotAggregateStagingOwner.ActorParticipant participant,
                ZLinkRelocationCancellation cancellation) {
            operations.add("prepare-actor");
            if (actorRuntime == null)
                return CompletableFuture.completedFuture(participant.actorId());
            return actorRuntime
                    .prepareRelocatedActor(
                            sessionNode.routingId().toString(),
                            participant.actorId(),
                            participant.actorType(),
                            participant.state(),
                            participant.restoreSnapshot(),
                            null,
                            cancellation,
                            participant.preparedActorRef())
                    .thenApply(actor -> actor);
        }

        @Override
        public CompletionStage<Void> publishSpot(PreparedSpot prepared) {
            operations.add("publish");
            live.add((String) prepared.surface());

            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> publishActor(
                PreparedSpot preparedSpot,
                Object prepared,
                String targetSpotId,
                Long targetOwnerGeneration) {
            operations.add("publish-actor");
            if (actorRuntime == null) {
                live.add((String) prepared);
                return CompletableFuture.completedFuture(null);
            }
            var actor = (ZLinkActorRuntime.PreparedTransferredActor) prepared;
            return actorRuntime
                    .publishPreparedTransferredActor(actor)
                    .thenApplyAsync(
                            ignored -> {
                                live.add(actor.actorId());
                                return null;
                            },
                            executor);
        }

        @Override
        public void completeActor(Object prepared) {
            operations.add("complete-actor");
            if (actorRuntime != null)
                actorRuntime.completePreparedTransferredActor(
                        (ZLinkActorRuntime.PreparedTransferredActor) prepared);
            if (drainActorOnComplete) executor.drain();
        }

        @Override
        public void publishTimers(PreparedSpot prepared) {
            operations.add("timers");
            lifecycleOpen = true;
        }

        @Override
        public CompletionStage<List<byte[]>> replaySpot(
                PreparedSpot prepared, ZLinkSpotAcceptedJournal.Record record) {
            assertTrue(lifecycleOpen, "durable backlog handler ran before target lifecycle open");
            assertEquals(
                    List.of("actor-a", "spot"),
                    live,
                    "durable backlog handler ran before target publication");
            int sequence = ++replaySequence;
            if (record.requestSequence().isPresent()) {
                operations.add("replay-request:" + sequence);
                return requestReplay == null
                        ? CompletableFuture.completedFuture(List.of(new byte[] {9}))
                        : requestReplay;
            }
            operations.add("replay-send:" + sequence);
            return CompletableFuture.completedFuture(List.of());
        }

        @Override
        public CompletionStage<Void> discardActor(Object prepared) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> discardSpot(PreparedSpot prepared) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class BoundActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new BoundActor(context));
        }
    }

    record BoundActor(ZLinkActorContext context) implements ZLinkActor {}

    record BoundPush(String value) {}

    static final class TestSpot implements ZLinkSpot<ZLinkActor> {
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
