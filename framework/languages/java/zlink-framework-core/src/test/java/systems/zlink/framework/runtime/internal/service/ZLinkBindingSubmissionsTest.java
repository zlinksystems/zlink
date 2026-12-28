package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

final class ZLinkBindingSubmissionsTest {
    private static final RoutingId OWNER = RoutingId.from("session-owner");
    private static final RoutingId SESSION = RoutingId.from("session");
    private static final ZLinkBindingSubmissions.Binding KEY =
            new ZLinkBindingSubmissions.Binding(OWNER, SESSION, 1);

    private final ZLinkBindingSubmissions submissions = new ZLinkBindingSubmissions();
    private final List<String> observed = new ArrayList<>();

    private CompletableFuture<Void> record(String label) {
        observed.add(label);
        return CompletableFuture.completedFuture(null);
    }

    @Test
    void turnReplyPrecedesLaterPushAndCloseOnTheSameBinding() {
        for (String reply : List.of("Response", "Error")) {
            observed.clear();
            var pushed = new CompletableFuture<Void>();
            submissions.submit(
                    KEY,
                    () -> {
                        observed.add("in-turn push");
                        return pushed;
                    });
            var result = new CompletableFuture<Void>();
            submissions.submit(
                    KEY,
                    () -> {
                        observed.add(reply);
                        return result;
                    });
            submissions.submit(KEY, () -> record("timer push"));
            submissions.submit(KEY, () -> record("close"));
            assertEquals(List.of("in-turn push"), observed);
            pushed.complete(null);
            assertEquals(List.of("in-turn push", reply), observed);
            result.complete(null);
            assertEquals(List.of("in-turn push", reply, "timer push", "close"), observed);
        }
    }

    @Test
    void transferredResultHoldsSecondSealUntilSubmissionAndDoesNotWaitForAck() {
        var writing = submissions.reserveRelay(KEY);
        var admitted = new CompletableFuture<Void>();
        var ack = new CompletableFuture<Void>();
        submissions.submit(KEY, () -> record("source push"));
        submissions.submit(KEY, () -> record("second 42"));
        assertTrue(observed.isEmpty());
        var delivery =
                ZLinkBindingSubmissions.submitRelay(
                        writing,
                        submitted -> {
                            observed.add("33");
                            admitted.thenRun(() -> submitted.complete(null));
                            return ack;
                        });
        assertEquals(List.of("33"), observed);
        admitted.complete(null);
        assertEquals(List.of("33", "source push", "second 42"), observed);
        assertFalse(delivery.toCompletableFuture().isDone());
        ack.complete(null);
        assertTrue(delivery.toCompletableFuture().isDone());
    }

    @Test
    void transferredReplyFollowsEarlier36_54And56Records() {
        for (String prior : List.of("36", "54", "56")) {
            observed.clear();
            var priorSubmission = new CompletableFuture<Void>();
            submissions.submit(
                    KEY,
                    () -> {
                        observed.add(prior);
                        return priorSubmission;
                    });
            var relay = submissions.reserveRelay(KEY);
            var replySubmitted = new CompletableFuture<Void>();
            var delivery =
                    ZLinkBindingSubmissions.submitRelay(
                            relay,
                            submitted -> {
                                observed.add("33");
                                submitted.complete(null);
                                return replySubmitted;
                            });

            assertEquals(List.of(prior), observed);
            assertFalse(delivery.toCompletableFuture().isDone());
            priorSubmission.complete(null);
            assertEquals(List.of(prior, "33"), observed);
            replySubmitted.complete(null);
            assertTrue(delivery.toCompletableFuture().isDone());
            relay.discard();
        }
    }

    @Test
    void targetFirstPushFollowsTheLastSourceTurnPush() {
        var sourcePush = new CompletableFuture<Void>();
        submissions.submit(
                KEY,
                () -> {
                    observed.add("last source turn push");
                    return sourcePush;
                });
        var transferredResult = submissions.reserveRelay(KEY);
        var acknowledgement = new CompletableFuture<Void>();
        var reply =
                ZLinkBindingSubmissions.submitRelay(
                        transferredResult,
                        submitted -> {
                            observed.add("33");
                            submitted.complete(null);
                            return acknowledgement;
                        });
        submissions.submit(KEY, () -> record("first target push"));

        assertEquals(List.of("last source turn push"), observed);
        sourcePush.complete(null);
        assertEquals(List.of("last source turn push", "33", "first target push"), observed);
        assertFalse(reply.toCompletableFuture().isDone());
        acknowledgement.complete(null);
        assertTrue(reply.toCompletableFuture().isDone());
        transferredResult.discard();
    }

    @Test
    void handoffReplayReplyIsSubmittedOnceBetweenBoundPushes() {
        var firstPush = new CompletableFuture<Void>();
        var reply = new CompletableFuture<Void>();
        var replies = new AtomicInteger();
        submissions.submit(
                KEY,
                () -> {
                    observed.add("36 before replay reply");
                    return firstPush;
                });
        var replyPlace = submissions.reserve(KEY);
        replyPlace.submit(
                () -> {
                    replies.incrementAndGet();
                    observed.add("56 replay reply");
                    return reply;
                });
        submissions.submit(KEY, () -> record("36 after replay reply"));

        assertEquals(List.of("36 before replay reply"), observed);
        firstPush.complete(null);
        assertEquals(List.of("36 before replay reply", "56 replay reply"), observed);
        reply.complete(null);
        assertEquals(
                List.of("36 before replay reply", "56 replay reply", "36 after replay reply"),
                observed);
        assertEquals(1, replies.get());
        replyPlace.discard();
    }

    @Test
    void aSecondTransferQueuesTargetPushBehindAnUnacknowledgedResultOnTheNewRoute() {
        var lease = submissions.reserveRelay(KEY);
        var firstAck = new CompletableFuture<String>();
        var nextAck = new CompletableFuture<String>();
        var admission = new CompletableFuture<Void>();
        var delivery =
                ZLinkBindingSubmissions.submitRelay(
                        lease,
                        accepted -> {
                            if (observed.isEmpty()) {
                                observed.add("first result");
                                accepted.complete(null);
                                return firstAck;
                            }
                            observed.add("replayed 33");
                            admission.thenRun(() -> accepted.complete(null));
                            return nextAck;
                        });
        submissions.disconnect(OWNER, new IllegalStateException("old connection ended"));
        submissions.submit(KEY, () -> record("new target push"));
        submissions.submit(KEY, () -> record("close"));
        firstAck.completeExceptionally(new IllegalStateException("no 46"));
        assertFalse(delivery.toCompletableFuture().isDone());
        assertEquals(List.of("first result"), observed);
        submissions.reconnect(OWNER);
        submissions.reconnect(OWNER);
        assertEquals(List.of("first result", "replayed 33"), observed);
        admission.complete(null);
        assertEquals(List.of("first result", "replayed 33", "new target push", "close"), observed);
        assertFalse(delivery.toCompletableFuture().isDone());
        nextAck.complete("46");
        assertEquals("46", delivery.toCompletableFuture().join());
        lease.discard();
        submissions.disconnect(OWNER, new IllegalStateException("retry complete"));
        submissions.submit(KEY, () -> record("after lease"));
        assertEquals("after lease", observed.getLast());
    }

    @Test
    void discardedJournalResultReleasesOnlyItsOwnPlace() {
        var first = submissions.reserve(KEY);
        var discarded = submissions.reserve(KEY);
        submissions.submit(KEY, () -> record("later"));
        var other = new ZLinkBindingSubmissions.Binding(OWNER, RoutingId.from("other"), 1);
        submissions.submit(other, () -> record("independent"));
        discarded.discard();
        assertEquals(List.of("independent"), observed);
        first.submit(() -> record("earlier"));
        assertEquals(List.of("independent", "earlier", "later"), observed);
    }

    @Test
    void ackFailureCannotReleaseAnInFlightSubmission() {
        var lease = submissions.reserveRelay(KEY);
        var admission = new CompletableFuture<Void>();
        var ack = new CompletableFuture<Void>();
        var delivery =
                ZLinkBindingSubmissions.submitRelay(
                        lease,
                        submitted -> {
                            admission.thenRun(() -> submitted.complete(null));
                            return ack;
                        });
        submissions.submit(KEY, () -> record("push"));
        ack.completeExceptionally(new java.util.concurrent.TimeoutException());
        assertTrue(delivery.toCompletableFuture().isCompletedExceptionally());
        lease.discard();
        assertTrue(observed.isEmpty());
        admission.complete(null);
        assertEquals(List.of("push"), observed);
    }

    @Test
    void journalCanRedeliverOnTheSameRouteAfterAnAckDeadline() {
        var lease = submissions.reserveRelay(KEY);
        var first =
                ZLinkBindingSubmissions.submitRelay(
                        lease,
                        submitted -> {
                            submitted.complete(null);
                            return CompletableFuture.failedFuture(
                                    new java.util.concurrent.TimeoutException());
                        });
        assertTrue(first.toCompletableFuture().isCompletedExceptionally());
        var pending = new CompletableFuture<String>();
        var retry =
                ZLinkBindingSubmissions.submitRelay(
                        lease,
                        submitted -> {
                            assertNull(submitted);
                            observed.add("retry 33");
                            return pending;
                        });
        submissions.disconnect(OWNER, new IllegalStateException("disconnected"));
        submissions.disconnect(null, new IllegalStateException("shutdown"));
        assertTrue(retry.toCompletableFuture().isCompletedExceptionally());
        assertEquals(List.of("retry 33"), observed);
    }

    @Test
    void disconnectedRelayAttemptCannotPrecedeOrderedReplays() {
        var first = submissions.reserveRelay(KEY);
        var second = submissions.reserveRelay(KEY);
        var oldAttemptStarted = new CompletableFuture<Void>();
        var wakeOldAttempt = new CompletableFuture<Void>();
        var firstAck = new CompletableFuture<String>();
        var oldAttemptCurrent = new CompletableFuture<Boolean>();
        var firstAttempts = new AtomicInteger();
        var sent = new ArrayList<String>();
        var firstDelivery =
                ZLinkBindingSubmissions.submitRelay(
                        first,
                        (submitted, current) -> {
                            if (firstAttempts.incrementAndGet() == 1) {
                                oldAttemptStarted.complete(null);
                                return wakeOldAttempt.thenCompose(
                                        ignored -> {
                                            boolean stillCurrent = current.getAsBoolean();
                                            oldAttemptCurrent.complete(stillCurrent);
                                            var failure = new IllegalStateException("old place");
                                            submitted.completeExceptionally(failure);
                                            return CompletableFuture.failedFuture(failure);
                                        });
                            }
                            assertTrue(current.getAsBoolean());
                            sent.add("33 A");
                            submitted.complete(null);
                            return firstAck;
                        });
        var secondDelivery =
                ZLinkBindingSubmissions.submitRelay(
                        second,
                        (submitted, current) -> {
                            assertTrue(current.getAsBoolean());
                            sent.add("33 B");
                            submitted.complete(null);
                            return CompletableFuture.completedFuture("46 B");
                        });

        oldAttemptStarted.join();
        submissions.disconnect(OWNER, new IllegalStateException("disconnected"));
        submissions.reconnect(OWNER);
        assertEquals(List.of("33 A", "33 B"), sent);
        assertEquals("46 B", secondDelivery.toCompletableFuture().join());

        wakeOldAttempt.complete(null);
        assertFalse(oldAttemptCurrent.join());
        assertEquals(List.of("33 A", "33 B"), sent);
        firstAck.complete("46 A");
        assertEquals("46 A", firstDelivery.toCompletableFuture().join());
        first.discard();
        second.discard();
    }

    @Test
    void oldBindingSubmissionIsRejectedAtTheSendLaneAfterReconnect() {
        var relay = submissions.reserveRelay(KEY);
        var acknowledgements = new ArrayList<CompletableFuture<String>>();
        var sent = new ArrayList<String>();
        var relayDelivery =
                ZLinkBindingSubmissions.submitRelay(
                        relay,
                        (submitted, current) -> {
                            assertTrue(current.getAsBoolean());
                            sent.add("33");
                            submitted.complete(null);
                            var acknowledgement = new CompletableFuture<String>();
                            acknowledgements.add(acknowledgement);
                            return acknowledgement;
                        });
        var oldSendLaneEntry = new CompletableFuture<BooleanSupplier>();
        var oldTransport = new CompletableFuture<Void>();
        var oldPush =
                submissions.submit(
                        KEY,
                        current -> {
                            oldSendLaneEntry.complete(current);
                            return oldTransport;
                        });

        var oldCurrent = oldSendLaneEntry.join();
        submissions.disconnect(OWNER, new IllegalStateException("disconnected"));
        submissions.reconnect(OWNER);
        assertEquals(List.of("33", "33"), sent);

        var newPush =
                submissions.submit(
                        KEY,
                        current -> {
                            if (current.getAsBoolean()) sent.add("36");
                            return CompletableFuture.completedFuture(null);
                        });

        assertFalse(oldCurrent.getAsBoolean());
        assertEquals(List.of("33", "33", "36"), sent);
        assertTrue(oldPush.toCompletableFuture().isCompletedExceptionally());
        assertTrue(newPush.toCompletableFuture().isDone());
        assertFalse(relayDelivery.toCompletableFuture().isDone());
        assertEquals(2, acknowledgements.size());

        acknowledgements.getLast().complete("46");
        assertEquals("46", relayDelivery.toCompletableFuture().join());
        relay.discard();
    }

    @Test
    void disconnectRetiresQueuedFramesBeforeReconnectionAndReplay() {
        var old = submissions.reserve(KEY);
        var queued = submissions.submit(KEY, () -> record("expired reply"));
        submissions.disconnect(OWNER, new IllegalStateException("disconnected"));
        assertTrue(queued.toCompletableFuture().isCompletedExceptionally());
        assertTrue(old.released());
        old.submit(() -> record("stale row"));
        var replay = submissions.reserve(KEY);
        submissions.submit(KEY, () -> record("new push"));
        assertTrue(observed.isEmpty());
        replay.submit(() -> record("unconfirmed 33"));
        assertEquals(List.of("unconfirmed 33", "new push"), observed);
    }

    @Test
    void synchronousRefusalAndShutdownBothReleaseTheBinding() {
        var first = submissions.reserve(KEY);
        var refused =
                submissions.submit(
                        KEY,
                        () -> {
                            throw new IllegalStateException("route ended");
                        });
        submissions.submit(KEY, () -> record("after refusal"));
        first.discard();
        assertTrue(refused.toCompletableFuture().isCompletedExceptionally());
        assertEquals(List.of("after refusal"), observed);
        var stalled = submissions.reserve(KEY);
        submissions.disconnect(null, new IllegalStateException("closed"));
        assertTrue(stalled.released());
    }
}
