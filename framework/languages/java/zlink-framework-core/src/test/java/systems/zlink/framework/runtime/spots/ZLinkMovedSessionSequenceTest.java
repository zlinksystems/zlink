package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireTargetFixture.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.binding.ZLinkMovedActorNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.*;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/**
 * The Actor owner accepts, for each binding, only a Session sequence larger than every one it
 * accepted before (02-session-actor-binding.ko.md:256-260). The rule also covers the messages that
 * waited for the publication of the moved Actor. Every message enters through the node.
 */
final class ZLinkMovedSessionSequenceTest {
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final RoutingId SESSION_OWNER = RoutingId.from("session-owner");
    private static final RoutingId SESSION = RoutingId.from("session");
    private static final PeerAuthorityFence SOURCE_FENCE =
            new PeerAuthorityFence(SOURCE, 11, "source-owner", 12);
    private static final PeerAuthorityFence SESSION_FENCE =
            new PeerAuthorityFence(SESSION_OWNER, 21, "session-owner", 31);
    private static final String ACTOR = "actor-a";
    private static final String SPOT = "room-a";
    private static final String ACTOR_KEY = ZLinkAuthorityKeyCodec.actor(ACTOR);
    private static final long EARLIER = 7;
    private static final long COMMITTED = 8;

    enum Move {
        AGGREGATE,
        ACTOR
    }

    @ParameterizedTest(name = "{0} request: {1}")
    @CsvSource({"AGGREGATE, true", "AGGREGATE, false", "ACTOR, true", "ACTOR, false"})
    void waitingMessageWithARepeatedOrSmallerSequenceDoesNotRun(Move move, boolean request)
            throws Exception {
        try (var fixture = new Fixture(move, List.of())) {
            fixture.relayed(EARLIER, request, 11, 1);
            var repeated = fixture.relayed(COMMITTED, request, 11, 2);
            var smaller = fixture.relayed(EARLIER, request, 10, 3);
            fixture.direct(request, 12, 4);
            var repeatedDirect = fixture.direct(request, 12, 5);
            fixture.node.takeReports();
            fixture.open();
            assertEquals(List.of(1, 4), fixture.executed);
            var queued = fixture.node.takeReports();
            assertEquals(3, queued.size(), queued.toString());
            for (var failure : List.of(repeated, smaller, repeatedDirect)) {
                assertStale(failure, request);
            }

            // The ordinary dispatch ends the same three messages with the same reports.
            assertStale(fixture.relayed(COMMITTED, request, 11, 2), request);
            assertStale(fixture.relayed(EARLIER, request, 10, 3), request);
            assertStale(fixture.direct(request, 12, 5), request);
            assertEquals(fixture.node.takeReports(), queued);
            assertEquals(List.of(), fixture.node.delivered);
            for (var report : queued) {
                assertTrue(report.contains("reason=stale_target"), report);
                assertTrue(
                        report.contains(request ? "action=reply_error" : "outcome=dropped"),
                        report);
            }
        }
    }

    /**
     * The order of a message that the source passed on and one that came directly is not defined
     * (04-relocation-flow.ko.md §5.1, §12), so the one that arrives first decides.
     */
    @ParameterizedTest(name = "{0} waiting: {1}")
    @CsvSource({"AGGREGATE, true", "AGGREGATE, false", "ACTOR, true", "ACTOR, false"})
    void directMessageThatArrivesFirstEndsTheEarlierOneThatTheSourcePassedOn(
            Move move, boolean waiting) throws Exception {
        try (var fixture = new Fixture(move, List.of())) {
            if (!waiting) fixture.open();
            fixture.direct(true, 12, 2);
            var late = fixture.relayed(EARLIER, true, 11, 1);
            fixture.direct(true, 13, 3);
            if (waiting) fixture.open();
            assertStale(late, true);
            assertEquals(List.of(2, 3), waiting ? fixture.executed : fixture.node.delivered);
        }
    }

    @ParameterizedTest
    @EnumSource(Move.class)
    void messagesInOrderAllRunWhicheverGenerationTheyName(Move move) throws Exception {
        try (var fixture = new Fixture(move, List.of())) {
            var failures =
                    List.of(
                            fixture.relayed(EARLIER, true, 11, 1),
                            fixture.relayed(COMMITTED, true, 12, 2),
                            fixture.direct(true, 13, 3));
            fixture.open();
            assertEquals(List.of(1, 2, 3), fixture.executed);
            assertFalse(fixture.relayed(EARLIER, true, 14, 4).isDone());
            assertFalse(fixture.direct(true, 15, 5).isDone());
            assertEquals(List.of(4, 5), fixture.node.delivered);
            assertTrue(failures.stream().noneMatch(CompletableFuture::isDone));
        }
    }

    /** The source accepted this work, so the target runs all of it and continues from it. */
    @ParameterizedTest(name = "{0} relayed: {1}")
    @CsvSource({"AGGREGATE, false", "AGGREGATE, true", "ACTOR, false", "ACTOR, true"})
    void workThatTheSourceAcceptedAlwaysRunsAndTheTargetContinuesFromItsSequence(
            Move move, boolean relayed) throws Exception {
        var saved = List.of(record(SOURCE_FENCE, 11, 1), record(SOURCE_FENCE, 12, 2));
        try (var fixture = new Fixture(move, saved)) {
            if (relayed) {
                fixture.stageRelayed(record(SOURCE_FENCE, 12, 3));
                fixture.stageRelayed(record(SOURCE_FENCE, 14, 4));
            }
            int last = relayed ? 14 : 12;
            var waiting = fixture.relayed(EARLIER, true, last, 5);
            fixture.open();
            assertEquals(relayed ? List.of(1, 2, 3, 4) : List.of(1, 2), fixture.executed);
            assertStale(waiting, true);
            assertStale(fixture.direct(true, last, 6), true);
            assertFalse(fixture.direct(true, last + 1, 7).isDone());
            assertEquals(List.of(7), fixture.node.delivered);
        }
    }

    @ParameterizedTest
    @EnumSource(Move.class)
    void firstMessageAfterThePublicationContinuesFromTheWaitingOnes(Move move) throws Exception {
        try (var fixture = new Fixture(move, List.of())) {
            fixture.relayed(COMMITTED, true, 11, 1);
            fixture.open();
            assertStale(fixture.direct(true, 11, 2), true);
            assertFalse(fixture.direct(true, 12, 3).isDone());
            assertEquals(List.of(1), fixture.executed);
            assertEquals(List.of(3), fixture.node.delivered);
        }
    }

    /** A message that the target refused was not accepted, so its sequence is still free. */
    @ParameterizedTest
    @EnumSource(Move.class)
    void messageThatTheAuthorityRefusedDoesNotAdvanceTheSequence(Move move) throws Exception {
        try (var fixture = new Fixture(move, List.of())) {
            fixture.leaseValid.set(false);
            var refused = fixture.relayed(COMMITTED, true, 12, 1);
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, kind(refused));
            fixture.leaseValid.set(true);
            assertFalse(fixture.relayed(COMMITTED, true, 11, 2).isDone());
            fixture.node.takeReports();
            fixture.open();
            assertEquals(List.of(2), fixture.executed);
            assertEquals(List.of(), fixture.node.takeReports());
        }
    }

    /** The refused confirmation answers the caller itself. */
    @ParameterizedTest(name = "confirmed: {0}")
    @ValueSource(booleans = {true, false})
    void repeatedMessageThatStillWaitsForItsConfirmationEndsOnce(boolean confirmed)
            throws Exception {
        try (var fixture = new Fixture(Move.ACTOR, List.of())) {
            var sessions = new ZLinkMovingSessions(fixture.node.spotNode(), fixture.request);
            var failures = new ArrayList<Throwable>();
            var confirmation = new CompletableFuture<Boolean>();
            assertTrue(sessions.queueWaiting(record(SOURCE_FENCE, 12, 1), null, failures::add));
            assertFalse(
                    sessions.queueWaiting(
                            record(SOURCE_FENCE, 12, 2), confirmation, failures::add));
            assertEquals(List.of(), failures);
            confirmation.complete(confirmed);
            assertEquals(confirmed ? 1 : 0, failures.size());
        }
    }

    /** Only a message of the moving binding uses its sequence. */
    @ParameterizedTest
    @EnumSource(Move.class)
    void workOfAnotherBindingDoesNotAdvanceTheSequence(Move move) throws Exception {
        var other =
                List.of(
                        record(SOURCE_FENCE, new BoundSessionTail(SESSION, 8, 50), 1),
                        record(
                                SOURCE_FENCE,
                                new BoundSessionTail(RoutingId.from("other-session"), 9, 50),
                                2));
        try (var fixture = new Fixture(move, other)) {
            assertFalse(fixture.relayed(EARLIER, true, 11, 3).isDone());
            fixture.open();
            assertEquals(List.of(1, 2, 3), fixture.executed);
        }
    }

    @ParameterizedTest
    @EnumSource(Move.class)
    void messageWithoutASessionHasNoSequence(Move move) throws Exception {
        try (var fixture = new Fixture(move, List.of())) {
            for (int value = 1; value <= 2; value++) {
                assertFalse(fixture.offer(SOURCE_FENCE, true, 1, COMMITTED, null, value).isDone());
            }
            fixture.open();
            assertEquals(List.of(1, 2), fixture.executed);
        }
    }

    /** Only the caller of a Request hears of it; a Send leaves the report alone. */
    private static void assertStale(CompletableFuture<Throwable> failure, boolean request) {
        if (request) assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, kind(failure));
        else assertFalse(failure.isDone());
    }

    private static ZLinkFrameworkErrorKind kind(CompletableFuture<Throwable> failure) {
        assertTrue(failure.isDone(), "the caller must hear of the refusal");
        return assertInstanceOf(ZLinkFrameworkException.class, failure.join()).kind();
    }

    private static WireRecord record(PeerAuthorityFence source, long sequence, int value) {
        return record(source, new BoundSessionTail(SESSION, 9, sequence), value);
    }

    private static WireRecord record(PeerAuthorityFence source, BoundSessionTail tail, int value) {
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                source,
                source,
                header(true, 0, EARLIER, tail, value),
                Map.of(),
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "Probe", "application/zlink-framework-json-v1", new byte[] {(byte) value}));
    }

    private static ActorMessage header(
            boolean request, int hop, long generation, BoundSessionTail tail, int value) {
        return new ActorMessage(
                request,
                request ? (long) value : null,
                1,
                value,
                hop,
                null,
                new ActorRouteFence(new ZLinkBackendActorRef(TARGET, ACTOR, 4), 17, generation, 23),
                tail);
    }

    private static final class Fixture implements AutoCloseable {
        final List<Integer> executed = new CopyOnWriteArrayList<>();
        final AtomicBoolean leaseValid = new AtomicBoolean(true);
        final ZLinkMovedActorNode node =
                new ZLinkMovedActorNode(TARGET, 17, ACTOR, 4, COMMITTED, 23);
        final AuthorityState authority = new AuthorityState();
        final ZLinkUserSpotRetireTargetEndpoint endpoint;
        final ZLinkSpotRetireControl.StageRequest request;

        Fixture(Move move, List<WireRecord> saved) {
            var coordinator =
                    new ZLinkAggregateRelocationCoordinator(
                            authority.proxy(), owner -> leaseValid.get());
            var participants = new ArrayList<ZLinkSpotRetireControl.ParticipantFence>();
            participants.add(
                    new ZLinkSpotRetireControl.ParticipantFence(
                            ACTOR_KEY, 1, ACTOR, "player", false, 4, EARLIER));
            if (move == Move.AGGREGATE) {
                participants.add(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                ZLinkAuthorityKeyCodec.spot(SPOT), 2, SPOT, "room", false, 3, 5));
            }
            var id = UUID.randomUUID();
            byte[] root = root(move, id, participants, saved);
            var storeRequest =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            id,
                            1,
                            1,
                            participants.stream().map(Fixture::storeParticipant).toList(),
                            ZLinkRelocationStreamFixture.receive(root),
                            new ZLinkMeshNodeDescriptorKey("mesh", TARGET),
                            17,
                            move == Move.AGGREGATE
                                    ? new ZLinkPlacementCapacityBundle(
                                            1,
                                            1,
                                            Optional.of(
                                                    new ZLinkSpotTypeCapacityDelta(
                                                            ZLinkPlacementObjectKind.USER_SPOT,
                                                            "room",
                                                            1)))
                                    : new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                            new ZLinkLocationOwnerToken("target-owner", 23),
                            "version-1");
            authority.seed(storeRequest);
            var prepared =
                    coordinator.prepare(storeRequest, () -> false).toCompletableFuture().join();
            endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            TARGET,
                            17,
                            coordinator,
                            new ZLinkUserSpotAggregateStagingOwner(
                                    new FakeStagingBackend(ZLinkExecutionLanePolicy.spot()) {
                                        @Override
                                        public CompletionStage<Optional<byte[]>> replayActor(
                                                PreparedSpot spot,
                                                Object actor,
                                                ZLinkActorAcceptedJournal.Record record) {
                                            executed.add((int) record.payload()[0]);
                                            return CompletableFuture.completedFuture(
                                                    Optional.empty());
                                        }
                                    }),
                            (kind, stableType) -> TestSpot.class,
                            (lane, queued) -> {
                                executed.add(
                                        (int)
                                                ZLinkActorAcceptedJournal.decode(queued.payload())
                                                        .payload()[0]);
                                return CompletableFuture.completedFuture(null);
                            },
                            sessionOwner(),
                            Duration.ofSeconds(1),
                            (published, cancellation) ->
                                    coordinator.normalizePublished(published, cancellation),
                            null,
                            null,
                            authority.proxy(),
                            new ZLinkStandaloneActorRelocationStagingOwner(new ActorBackend()),
                            null,
                            moved -> new ZLinkMovingSessions(node.spotNode(), moved));
            request =
                    new ZLinkSpotRetireControl.StageRequest(
                            new ZLinkSpotRetireControl.Fence(id, 1),
                            SOURCE,
                            11,
                            "source-owner",
                            12,
                            TARGET,
                            17,
                            "target-owner",
                            23,
                            "mesh",
                            SPOT,
                            move == Move.AGGREGATE ? "room" : "player",
                            false,
                            false,
                            ZLinkRelocationStreamFixture.receive(root),
                            participants,
                            List.of(
                                    new ZLinkSpotRetireControl.SessionRouteFence(
                                            ACTOR,
                                            4,
                                            EARLIER,
                                            "version-1",
                                            SESSION_OWNER,
                                            21,
                                            "session-owner",
                                            31,
                                            SESSION,
                                            9)));
            var publication =
                    new CompletableFuture<ZLinkAggregateRelocationCoordinator.Published>();
            endpoint.stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> publication.getNow(null)))
                    .toCompletableFuture()
                    .join();
            node.spotNode().setRelocationStagingIngressHandler(endpoint);
            publication.complete(
                    coordinator
                            .commit(prepared, List.of(), () -> false)
                            .toCompletableFuture()
                            .join());
        }

        private static byte[] root(
                Move move,
                UUID id,
                List<ZLinkSpotRetireControl.ParticipantFence> participants,
                List<WireRecord> saved) {
            var journal = new ArrayList<ZLinkQueuedWireRecord>();
            for (var record : saved) {
                journal.add(new ZLinkQueuedWireRecord(journal.size() + 1L, record));
            }
            if (move == Move.ACTOR) {
                return ZLinkCanonicalActorRelocationEnvelope.encode(
                        id, ACTOR, 4, EARLIER, false, new byte[0], journal);
            }
            return ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                    new ZLinkUserSpotAggregateStagingOwner.Request(
                            TestSpot.class,
                            "room",
                            SPOT,
                            3,
                            new byte[0],
                            false,
                            new byte[0],
                            List.of(
                                    new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                            ACTOR,
                                            "player",
                                            new byte[0],
                                            false,
                                            new ZLinkBackendActorRef(TARGET, ACTOR, 4))),
                            journal.isEmpty() ? Map.of() : Map.of("actor:" + ACTOR, journal)),
                    id,
                    5,
                    1,
                    participants);
        }

        private static ZLinkAggregateRelocationCoordinator.Participant storeParticipant(
                ZLinkSpotRetireControl.ParticipantFence participant) {
            boolean actor = participant.objectKind() == 1;
            return new ZLinkAggregateRelocationCoordinator.Participant(
                    participant.authorityKey(),
                    actor ? ZLinkPlacementObjectKind.ACTOR : ZLinkPlacementObjectKind.USER_SPOT,
                    participant.objectGeneration(),
                    participant.sourceAuthorityOwnerGeneration(),
                    "version-1",
                    ZLinkAuthorityGenerationTransition.NEW_OWNER,
                    actor
                            ? new ZLinkActorAuthorityPayloadCodec()
                                    .encode(
                                            ZLinkActorAuthorityPayloadCodec.State.READY,
                                            "player",
                                            ACTOR,
                                            SPOT,
                                            1,
                                            1,
                                            "source-owner",
                                            12,
                                            "mesh",
                                            SOURCE,
                                            11)
                            : sourceAuthority(SPOT, SOURCE),
                    "[]".getBytes(StandardCharsets.UTF_8));
        }

        /** Accepts the route switch the endpoint sends to the Session owner. */
        private static ZLinkSessionRelocationPeerClient sessionOwner() {
            return new ZLinkSessionRelocationPeerClient(
                    (ZLinkInternalMeshNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalMeshNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalMeshNode.class},
                                    (proxy, method, arguments) -> {
                                        assertEquals(
                                                "sendSessionRelocationRoute", method.getName());
                                        return CompletableFuture.completedFuture(null);
                                    }));
        }

        /** A message that the previous owner passed on. */
        CompletableFuture<Throwable> relayed(
                long generation, boolean request, long sequence, int value) {
            return offer(
                    SOURCE_FENCE,
                    request,
                    1,
                    generation,
                    new BoundSessionTail(SESSION, 9, sequence),
                    value);
        }

        /** A message that the Session owner sent here itself. */
        CompletableFuture<Throwable> direct(boolean request, long sequence, int value) {
            return offer(
                    SESSION_FENCE,
                    request,
                    0,
                    COMMITTED,
                    new BoundSessionTail(SESSION, 9, sequence),
                    value);
        }

        CompletableFuture<Throwable> offer(
                PeerAuthorityFence source,
                boolean request,
                int hop,
                long generation,
                BoundSessionTail tail,
                int value) {
            var failure = new CompletableFuture<Throwable>();
            assertTrue(
                    node.receive(
                            source,
                            header(request, hop, generation, tail, value),
                            value,
                            parts -> parts.forEach(Message::close),
                            failure::complete));
            return failure;
        }

        void stageRelayed(WireRecord record) {
            endpoint.stageRelayedRecord(request, record).toCompletableFuture().join();
        }

        void open() throws Exception {
            endpoint.publish(
                            request, endpoint.prepareCompletions(request, List.of(), Runnable::run))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            node.close();
        }

        private final class ActorBackend
                implements ZLinkStandaloneActorRelocationStagingOwner.Backend {
            @Override
            public CompletionStage<Object> prepare(
                    ZLinkStandaloneActorRelocationStagingOwner.Request request,
                    byte[] state,
                    ZLinkRelocationCancellation cancellation) {
                return CompletableFuture.completedFuture(new ZLinkActorRelocationTestQueue());
            }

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
                return ((ZLinkActorRelocationTestQueue) actor).admit(records, replay);
            }

            @Override
            public CompletionStage<Optional<LocalActorReply>> replay(
                    Object actor,
                    ZLinkStandaloneActorRelocationStagingOwner.Request request,
                    ZLinkActorAcceptedJournal.Record record) {
                executed.add((int) record.payload()[0]);
                return CompletableFuture.completedFuture(Optional.empty());
            }

            @Override
            public CompletionStage<Void> publish(
                    Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void openAdmission(Object actor) {
                ((ZLinkActorRelocationTestQueue) actor).open();
            }

            @Override
            public CompletionStage<Void> discard(
                    Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
                return ((ZLinkActorRelocationTestQueue) actor).discard();
            }
        }
    }
}
