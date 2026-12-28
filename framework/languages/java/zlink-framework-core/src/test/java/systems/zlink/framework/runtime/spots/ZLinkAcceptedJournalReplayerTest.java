package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ZLinkAcceptedJournalReplayerTest {
    @ParameterizedTest
    @CsvSource({"spot,false", "actor,false", "actor,true"})
    void failureReachesTheExistingReplyOwnerAndPreservesTheQueuedTerminal(
            String lane, boolean relayFails) {
        var original = new IllegalStateException("adopted handler failed");
        var relayFailure = new IllegalStateException("reply relay failed");
        var spotHandler = new CompletableFuture<List<byte[]>>();
        var actorHandler = new CompletableFuture<Optional<byte[]>>();
        var relay = new CompletableFuture<Void>();
        var observed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        record -> spotHandler,
                        record -> actorHandler,
                        new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                            @Override
                            public CompletionStage<Void> completeSpot(
                                    ZLinkSpotAcceptedJournal.Record request,
                                    long sequence,
                                    List<byte[]> reply,
                                    Throwable failure) {
                                observed.set(failure);
                                return relay;
                            }

                            @Override
                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record request,
                                    long sequence,
                                    Optional<byte[]> reply,
                                    Throwable failure) {
                                observed.set(failure);
                                return relay;
                            }
                        });
        var record =
                lane.equals("spot")
                        ? ZLinkAcceptedJournalTestRecords.spot(
                                "source", "room-a", 41, "query", Map.of(), new byte[0])
                        : ZLinkAcceptedJournalTestRecords.actor(
                                "actor-a", 41, "query", Map.of(), new byte[0]);
        var terminal =
                replayer.replay(
                                lane.equals("spot") ? "spot" : "actor:actor-a",
                                new ZLinkQueuedWireRecord(1, record))
                        .toCompletableFuture();
        assertFalse(terminal.isDone());
        if (lane.equals("spot")) spotHandler.completeExceptionally(original);
        else actorHandler.completeExceptionally(original);
        assertSame(original, observed.get());
        assertFalse(
                terminal.isDone(), "the original terminal must retain its reply-owner completion");
        if (relayFails) relay.completeExceptionally(relayFailure);
        else relay.complete(null);
        assertSame(original, assertThrows(CompletionException.class, terminal::join).getCause());
        assertArrayEquals(
                relayFails ? new Throwable[] {relayFailure} : new Throwable[0],
                original.getSuppressed());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void publishNeverEntersTheReplyPath(boolean handlerFails) {
        var failure = new IllegalStateException("subscription handler failed");
        var dispatched = new ArrayList<String>();
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        record -> {
                            dispatched.add(
                                    record.publication().channelName()
                                            + "/"
                                            + record.publication().topic());
                            return handlerFails
                                    ? CompletableFuture.failedFuture(failure)
                                    : CompletableFuture.completedFuture(List.of());
                        },
                        record -> CompletableFuture.failedFuture(new AssertionError()),
                        rejectingRelay());
        var queued = new ZLinkQueuedWireRecord(1, publishRecord());
        var terminal = new CompletableFuture<Void>();
        var observed = new ArrayList<CompletionStage<Void>>();

        var turns =
                List.of(
                        replayer.replay("spot", queued),
                        replayer.prepareReplay("spot", queued, terminal, observed::add).get());
        if (handlerFails) terminal.completeExceptionally(failure);
        else terminal.complete(null);

        assertEquals(List.of("events/orders", "events/orders"), dispatched);
        var results = new ArrayList<>(turns);
        results.addAll(observed);
        for (var result : results) {
            if (handlerFails) {
                assertSame(
                        failure,
                        assertThrows(
                                        CompletionException.class,
                                        () -> result.toCompletableFuture().join())
                                .getCause());
            } else {
                result.toCompletableFuture().join();
            }
        }
        assertEquals(0, failure.getSuppressed().length, "the reply path must stay untouched");
    }

    private static WireRecord publishRecord() {
        try (Message payload = Message.from("payload")) {
            return ZLinkAcceptedJournalTestRecords.publish("events", "orders", List.of(payload));
        }
    }

    private static ZLinkAcceptedJournalReplayer.ReplyRelay rejectingRelay() {
        return new ZLinkAcceptedJournalReplayer.ReplyRelay() {
            @Override
            public CompletionStage<Void> completeSpot(
                    ZLinkSpotAcceptedJournal.Record request,
                    long acceptedSequence,
                    List<byte[]> reply,
                    Throwable failure) {
                return CompletableFuture.failedFuture(new AssertionError("unexpected Spot reply"));
            }

            @Override
            public CompletionStage<Void> completeActor(
                    ZLinkActorAcceptedJournal.Record request,
                    long acceptedSequence,
                    Optional<byte[]> reply,
                    Throwable failure) {
                return CompletableFuture.failedFuture(new AssertionError("unexpected Actor reply"));
            }
        };
    }

    @Test
    void decodesSpotRequestAndRelaysReplyAfterDispatch() {
        List<String> order = new ArrayList<>();
        WireRecord encoded;
        try (var received =
                new ZLinkBackendReceived(
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult
                                .OK,
                        Optional.of(RoutingId.from("source")),
                        Optional.of("room-a"),
                        Optional.of(17L),
                        MetadataFrame.getDefaultInstance(),
                        ZLinkAcceptedJournalTestRecords.spot(
                                "room-a", "room-b", 17, "probe", Map.of(), new byte[] {1}),
                        List.of(Message.from(new byte[] {1})),
                        null,
                        () -> {})) {
            encoded = ZLinkSpotAcceptedJournal.encode(received);
        }
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        request -> {
                            order.add("dispatch");
                            return CompletableFuture.completedFuture(List.of(new byte[] {9}));
                        },
                        request -> CompletableFuture.completedFuture(Optional.empty()),
                        new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                            @Override
                            public CompletionStage<Void> completeSpot(
                                    ZLinkSpotAcceptedJournal.Record request,
                                    long acceptedSequence,
                                    List<byte[]> reply,
                                    Throwable failure) {
                                order.add("reply:" + request.requestSequence().orElseThrow());
                                assertEquals(1, acceptedSequence);
                                assertArrayEquals(new byte[] {9}, reply.get(0));
                                return CompletableFuture.completedFuture(null);
                            }

                            @Override
                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record request,
                                    long acceptedSequence,
                                    Optional<byte[]> reply,
                                    Throwable failure) {
                                return CompletableFuture.failedFuture(
                                        new AssertionError("unexpected Actor reply"));
                            }
                        });

        replayer.replay("spot", new ZLinkQueuedWireRecord(1, encoded)).toCompletableFuture().join();

        assertEquals(List.of("dispatch", "reply:17"), order);
    }

    @Test
    void actorLaneMustMatchEncodedActorAndPreservesHeader() {
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(41L),
                        "probe",
                        Map.of());
        WireRecord encoded;
        try (Message payload = Message.from(new byte[] {3})) {
            encoded =
                    ZLinkActorAcceptedJournal.encode(
                            "actor-a",
                            header,
                            payload,
                            ZLinkAcceptedJournalTestRecords.actor(
                                    "actor-a", 41, "probe", Map.of(), new byte[] {3}));
        }
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        request -> CompletableFuture.completedFuture(List.of()),
                        request -> {
                            assertEquals("actor-a", request.actorId());
                            assertEquals(41L, request.header().requestSequence().orElseThrow());
                            return CompletableFuture.completedFuture(Optional.of(new byte[] {7}));
                        },
                        new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                            @Override
                            public CompletionStage<Void> completeSpot(
                                    ZLinkSpotAcceptedJournal.Record request,
                                    long acceptedSequence,
                                    List<byte[]> reply,
                                    Throwable failure) {
                                return CompletableFuture.failedFuture(
                                        new AssertionError("unexpected Spot reply"));
                            }

                            @Override
                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record request,
                                    long acceptedSequence,
                                    Optional<byte[]> reply,
                                    Throwable failure) {
                                assertEquals(1, acceptedSequence);
                                assertArrayEquals(new byte[] {7}, reply.orElseThrow());
                                return CompletableFuture.completedFuture(null);
                            }
                        });

        var bareLane =
                assertThrows(
                        CompletionException.class,
                        () ->
                                replayer.replay("actor-a", new ZLinkQueuedWireRecord(1, encoded))
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(IllegalArgumentException.class, bareLane.getCause());
        assertEquals("unknown accepted journal lane: actor-a", bareLane.getCause().getMessage());

        replayer.replay("actor:actor-a", new ZLinkQueuedWireRecord(1, encoded))
                .toCompletableFuture()
                .join();

        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkAcceptedJournalReplayer.requireReplayable("actor:actor-b", encoded));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("replyBoundaries")
    void queuedActorHasOneReplyOwnerAcrossRejectHandlerRelayAndTransfer(ReplyBoundary boundary) {
        var replies = new ArrayList<String>();
        var original = new IllegalStateException("handler or admission failed");
        var relayFailure = new IllegalArgumentException("reply relay failed");
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        record -> CompletableFuture.completedFuture(List.of()),
                        record ->
                                boundary == ReplyBoundary.HANDLER_FAILURE
                                        ? CompletableFuture.failedFuture(original)
                                        : CompletableFuture.completedFuture(
                                                Optional.of(new byte[] {7})),
                        new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                            public CompletionStage<Void> completeSpot(
                                    ZLinkSpotAcceptedJournal.Record record,
                                    long sequence,
                                    List<byte[]> reply,
                                    Throwable failure) {
                                throw new AssertionError();
                            }

                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record record,
                                    long sequence,
                                    Optional<byte[]> reply,
                                    Throwable failure) {
                                if (failure != null) {
                                    assertSame(original, failure);
                                    replies.add("failure:" + sequence);
                                    return CompletableFuture.completedFuture(null);
                                }
                                replies.add("reply:" + sequence);
                                return boundary == ReplyBoundary.REPLY_RELAY_FAILURE
                                        ? CompletableFuture.failedFuture(relayFailure)
                                        : CompletableFuture.completedFuture(null);
                            }
                        });
        var queued =
                new ZLinkQueuedWireRecord(
                        11,
                        ZLinkAcceptedJournalTestRecords.actor(
                                "actor-a", 41, "probe", Map.of(), new byte[] {3}));
        var terminal = new CompletableFuture<Void>();
        var observed = new ArrayList<CompletionStage<Void>>();
        var operation = replayer.prepareReplay("actor:actor-a", queued, terminal, observed::add);
        assertTrue(replies.isEmpty());
        if (boundary == ReplyBoundary.REJECT_BEFORE_START) terminal.completeExceptionally(original);
        else if (boundary == ReplyBoundary.TRANSFER_UNSTARTED) terminal.complete(null);
        else
            operation
                    .get()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) terminal.complete(null);
                                else terminal.completeExceptionally(failure);
                            });
        var result = observed.getFirst().toCompletableFuture();
        assertTrue(
                result.isDone(),
                "an unstarted transferred Entry must not wait for its dispatch result");
        if (boundary != ReplyBoundary.TRANSFER_UNSTARTED) {
            var failure = assertThrows(CompletionException.class, result::join);
            assertSame(
                    boundary == ReplyBoundary.REPLY_RELAY_FAILURE ? relayFailure : original,
                    failure.getCause());
            assertEquals(
                    List.of(
                            boundary == ReplyBoundary.REPLY_RELAY_FAILURE
                                    ? "reply:11"
                                    : "failure:11"),
                    replies,
                    "relay failure must not trigger another error reply");
        } else {
            result.join();
            assertTrue(replies.isEmpty(), "old transferred Entry has no reply ownership");
            var nextTerminal = new CompletableFuture<Void>();
            var nextOperation =
                    replayer.prepareReplay("actor:actor-a", queued, nextTerminal, observed::add);
            nextOperation.get().whenComplete((ignored, failure) -> nextTerminal.complete(null));
            assertTrue(observed.getLast().toCompletableFuture().isDone());
            observed.getLast().toCompletableFuture().join();
            assertEquals(List.of("reply:11"), replies, "only the next owner replies");
        }
    }

    @Test
    void replayReplyOwnsBindingSubmissionBeforeStorePublishAndDoesNotHoldActorTurn()
            throws Exception {
        var binding =
                new ZLinkBindingSubmissions.Binding(
                        RoutingId.from("session-owner"), RoutingId.from("session"), 1);
        var submissions = new ZLinkBindingSubmissions();
        var storePublish = new CompletableFuture<Void>();
        var events = new ArrayList<String>();
        var replayer =
                new ZLinkAcceptedJournalReplayer(
                        record -> CompletableFuture.completedFuture(List.of()),
                        record -> CompletableFuture.completedFuture(Optional.of(new byte[] {7})),
                        new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                            public ZLinkBindingSubmissions.Relay reserveActorReply(
                                    ZLinkActorAcceptedJournal.Record record) {
                                return submissions.reserveRelay(binding);
                            }

                            public CompletionStage<Void> completeSpot(
                                    ZLinkSpotAcceptedJournal.Record record,
                                    long sequence,
                                    List<byte[]> reply,
                                    Throwable failure) {
                                throw new AssertionError();
                            }

                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record record,
                                    long sequence,
                                    Optional<byte[]> reply,
                                    Throwable failure) {
                                throw new AssertionError(
                                        "replay must use its reserved reply place");
                            }

                            public CompletionStage<Void> completeActor(
                                    ZLinkActorAcceptedJournal.Record record,
                                    long sequence,
                                    Optional<byte[]> reply,
                                    Throwable failure,
                                    ZLinkBindingSubmissions.Relay place) {
                                return storePublish.thenCompose(
                                        ignored ->
                                                ZLinkBindingSubmissions.submitRelay(
                                                        place,
                                                        submitted -> {
                                                            events.add("reply");
                                                            submitted.complete(null);
                                                            return CompletableFuture
                                                                    .completedFuture(null);
                                                        }));
                            }
                        });
        var queued =
                new ZLinkQueuedWireRecord(
                        11,
                        ZLinkAcceptedJournalTestRecords.actor(
                                "actor-a", 41, "probe", Map.of(), new byte[] {3}));
        var terminal = new CompletableFuture<Void>();
        var observed = new ArrayList<CompletionStage<Void>>();
        var dispatch = replayer.prepareReplay("actor:actor-a", queued, terminal, observed::add);

        dispatch.get().toCompletableFuture().get();
        var boundPush =
                submissions.submit(
                        binding,
                        () -> {
                            events.add("bound push");
                            return CompletableFuture.completedFuture(null);
                        });
        terminal.complete(null);
        assertTrue(terminal.isDone(), "the Actor turn must finish while Store publish is pending");
        assertFalse(boundPush.toCompletableFuture().isDone());

        storePublish.complete(null);
        boundPush.toCompletableFuture().get();
        assertEquals(List.of("reply", "bound push"), events);
    }

    @Test
    void handlerPushThatItAwaitsRunsBeforeItsReplayReply() throws Exception {
        var binding =
                new ZLinkBindingSubmissions.Binding(
                        RoutingId.from("owner"), RoutingId.from("session"), 1);
        var submissions = new ZLinkBindingSubmissions();
        var storePublish = new CompletableFuture<Void>();
        var events = new ArrayList<String>();
        var pushSubmitted = new CompletableFuture<Void>();
        var replayer =
                orderedReplayer(
                        binding,
                        submissions,
                        events,
                        record -> storePublish,
                        record -> {
                            var handlerPush =
                                    submissions.submit(
                                            binding,
                                            () -> {
                                                events.add("handler push");
                                                return CompletableFuture.completedFuture(null);
                                            });
                            pushSubmitted.complete(null);
                            return handlerPush.thenApply(ignored -> Optional.of(new byte[] {7}));
                        });
        var terminal = new CompletableFuture<Void>();
        var observed = new ArrayList<CompletionStage<Void>>();
        var queued = queuedActor(11);
        var dispatch = replayer.prepareReplay("actor:actor-a", queued, terminal, observed::add);

        var actorTurn = dispatch.get();
        pushSubmitted.get(5, java.util.concurrent.TimeUnit.SECONDS);
        assertTrue(
                events.contains("handler push"),
                "the handler's bound push must not wait behind its own reply reservation");
        actorTurn.toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        terminal.complete(null);
        var laterPush =
                submissions.submit(
                        binding,
                        () -> {
                            events.add("later push");
                            return CompletableFuture.completedFuture(null);
                        });
        assertFalse(laterPush.toCompletableFuture().isDone());

        storePublish.complete(null);
        observed.getFirst().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        laterPush.toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(List.of("handler push", "reply:11", "later push"), events);
    }

    @Test
    void preparedReplayRepliesFollowEachHandlersBoundPushes() throws Exception {
        var binding =
                new ZLinkBindingSubmissions.Binding(
                        RoutingId.from("owner"), RoutingId.from("session"), 1);
        var submissions = new ZLinkBindingSubmissions();
        var events = new ArrayList<String>();
        var replayer =
                orderedReplayer(
                        binding,
                        submissions,
                        events,
                        record -> CompletableFuture.completedFuture(null),
                        record -> {
                            long sequence = record.header().requestSequence().orElseThrow();
                            submissions.submit(
                                    binding,
                                    () -> {
                                        events.add("push:" + sequence);
                                        return CompletableFuture.completedFuture(null);
                                    });
                            return CompletableFuture.completedFuture(
                                    Optional.of(new byte[] {(byte) sequence}));
                        });
        var firstTerminal = new CompletableFuture<Void>();
        var secondTerminal = new CompletableFuture<Void>();
        var observed = new ArrayList<CompletionStage<Void>>();
        var first =
                replayer.prepareReplay(
                        "actor:actor-a", queuedActor(11), firstTerminal, observed::add);
        var second =
                replayer.prepareReplay(
                        "actor:actor-a", queuedActor(12), secondTerminal, observed::add);

        first.get().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        firstTerminal.complete(null);
        observed.getFirst().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        second.get().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        secondTerminal.complete(null);
        observed.getLast().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);

        assertEquals(List.of("push:11", "reply:11", "push:12", "reply:12"), events);
    }

    private static ZLinkAcceptedJournalReplayer orderedReplayer(
            ZLinkBindingSubmissions.Binding binding,
            ZLinkBindingSubmissions submissions,
            List<String> events,
            Function<ZLinkActorAcceptedJournal.Record, CompletionStage<Void>> storePublish,
            ZLinkAcceptedJournalReplayer.ActorDispatch actorDispatch) {
        return new ZLinkAcceptedJournalReplayer(
                record -> CompletableFuture.completedFuture(List.of()),
                actorDispatch,
                new ZLinkAcceptedJournalReplayer.ReplyRelay() {
                    @Override
                    public ZLinkBindingSubmissions.Relay reserveActorReply(
                            ZLinkActorAcceptedJournal.Record record) {
                        return submissions.reserveRelay(binding);
                    }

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
                        throw new AssertionError("replay must use its reply reservation");
                    }

                    @Override
                    public CompletionStage<Void> completeActor(
                            ZLinkActorAcceptedJournal.Record record,
                            long sequence,
                            Optional<byte[]> reply,
                            Throwable failure,
                            ZLinkBindingSubmissions.Relay reservation) {
                        return storePublish
                                .apply(record)
                                .thenCompose(
                                        ignored ->
                                                ZLinkBindingSubmissions.submitRelay(
                                                        reservation,
                                                        submitted -> {
                                                            events.add("reply:" + sequence);
                                                            submitted.complete(null);
                                                            return CompletableFuture
                                                                    .completedFuture(null);
                                                        }));
                    }
                });
    }

    private static ZLinkQueuedWireRecord queuedActor(long sequence) {
        return new ZLinkQueuedWireRecord(
                sequence,
                ZLinkAcceptedJournalTestRecords.actor(
                        "actor-a", sequence, "probe", Map.of(), new byte[] {3}));
    }

    private enum ReplyBoundary {
        REJECT_BEFORE_START,
        HANDLER_FAILURE,
        REPLY_RELAY_FAILURE,
        TRANSFER_UNSTARTED
    }

    private static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            replyBoundaries() {
        return java.util.stream.IntStream.range(0, 20)
                .boxed()
                .flatMap(ignored -> java.util.Arrays.stream(ReplyBoundary.values()))
                .map(org.junit.jupiter.params.provider.Arguments::of);
    }
}
