package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.AdmitPermit;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.AdmitPermitReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.ConnectionRef;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Enqueue;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.EnqueueReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReport;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReportReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.ReleasePermit;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkAdmissionQueueSubmissionTest {
    private static final int LIMIT = 16;
    private static final String STREAM = "login";
    private final ZLinkAdmissionTickets tickets =
            new ZLinkAdmissionTickets(AdmissionQueueFixture.KEY, null);
    private final ZLinkAdmissionQueueState state =
            new ZLinkAdmissionQueueState(tickets, null, () -> 0L, 1L);
    private final Spot spot = new Spot();

    @Test
    void submitsInOrderAsCapacityReturns() {
        var node = node(1);
        var results = fill(node, LIMIT * 3);
        assertEquals(LIMIT, spot.calls.size());
        for (int i = 0; i < results.size(); i++) {
            assertEquals(Math.min(results.size(), LIMIT + i), spot.calls.size());
            assertEquals(encoded(i), spot.calls.get(i).request().connection().sessionRid());
            spot.reply(i);
            assertTrue(results.get(i).isDone());
            assertEquals(i + 1, results.get(i).join().delivery().position());
        }
    }

    @Test
    void nodesShareTheSpotWithIndependentSubmissionLimits() {
        var firstNode = node(1);
        var secondNode = node(2);
        var first = CompletableFuture.supplyAsync(() -> fill(firstNode, LIMIT * 2));
        var second = fill(secondNode, LIMIT * 2);
        var firstResults = first.join();
        assertEquals(LIMIT * 2, spot.calls.size());
        assertEquals(LIMIT, spot.inFlight(1));
        assertEquals(LIMIT, spot.inFlight(2));
        for (int i = 0; i < LIMIT * 4; i++) {
            spot.reply(i);
            assertTrue(spot.calls.size() - i - 1 <= LIMIT * 2);
            assertTrue(spot.inFlight(1) <= LIMIT);
            assertTrue(spot.inFlight(2) <= LIMIT);
        }
        assertTrue(firstResults.stream().allMatch(CompletableFuture::isDone));
        assertTrue(second.stream().allMatch(CompletableFuture::isDone));
    }

    @Test
    void reportAndAdmitCompleteWhileEnqueuesWait() {
        var node = node(1);
        var results = fill(node, LIMIT * 2);
        assertEquals(LIMIT, spot.calls.size());
        var report = node.reportOnce().toCompletableFuture();
        assertTrue(report.isDone());
        report.join();
        var permit = node.acquirePermit(STREAM, rid(0)).toCompletableFuture();
        assertTrue(permit.isDone());
        assertInstanceOf(ZLinkAdmissionQueueNode.Granted.class, permit.join());
        assertEquals(1, spot.admits);
        assertTrue(results.stream().noneMatch(CompletableFuture::isDone));
        node.close();
    }

    @Test
    void repeatedRegistrationsKeepTheirOrderAndConsultTheSpotAgain() {
        var node = node(1);
        fill(node, LIMIT);
        var first = enqueue(node, LIMIT);
        var other = enqueue(node, LIMIT + 1);
        var repeated = enqueue(node, LIMIT);
        assertEquals(LIMIT, spot.calls.size());
        spot.reply(0);
        spot.reply(1);
        spot.reply(2);
        spot.reply(LIMIT);
        spot.reply(LIMIT + 1);
        spot.reply(LIMIT + 2);
        assertTrue(first.isDone() && other.isDone() && repeated.isDone());
        assertEquals(4, first.join().delivery().position());
        assertEquals(5, other.join().delivery().position());
        assertEquals(first.join(), repeated.join());
        var again = enqueue(node, LIMIT);
        spot.reply(LIMIT + 3);
        assertTrue(again.isDone());
        assertEquals(first.join(), again.join());
        node.close();
    }

    @Test
    void cancellationAndSessionEndRemoveWaitingSubmissions() {
        var node = node(1);
        var results = fill(node, LIMIT + 3);
        var duplicate = enqueue(node, LIMIT + 1);
        assertTrue(results.get(LIMIT).cancel(false));
        node.sessionEnded(STREAM, rid(LIMIT + 1));
        assertTrue(results.get(LIMIT + 1).isCancelled());
        assertTrue(duplicate.isCancelled());
        assertEquals(LIMIT, spot.calls.size());
        spot.reply(0);
        assertEquals(encoded(LIMIT + 2), spot.calls.get(LIMIT).request().connection().sessionRid());
        node.close();
    }

    @Test
    void sessionEndPreventsLateInsertionAndSubmissionDuringDrain() {
        var node = node(1);
        fill(node, LIMIT);
        var start = new CompletableFuture<Void>();
        var disconnected = new AtomicBoolean();
        var request =
                start.thenApplyAsync(
                        ignored ->
                                node.enqueue(STREAM, rid(LIMIT), disconnected::get)
                                        .toCompletableFuture());
        var end =
                start.thenRunAsync(
                        () -> {
                            disconnected.set(true);
                            node.sessionEnded(STREAM, rid(LIMIT));
                        });
        start.complete(null);
        end.join();
        assertTrue(request.join().isCancelled());
        node.reportOnce().toCompletableFuture().join();
        var late = node.enqueue(STREAM, rid(LIMIT), disconnected::get).toCompletableFuture();
        assertTrue(late.isCancelled());
        var next = enqueue(node, LIMIT + 1);
        spot.reply(0);
        assertEquals(LIMIT + 1, spot.calls.size());
        assertEquals(encoded(LIMIT + 1), spot.calls.get(LIMIT).request().connection().sessionRid());
        spot.reply(LIMIT);
        assertTrue(next.isDone());
        node.close();
    }

    @Test
    void disconnectedSessionIsCancelledBeforeSubmission() {
        var node = node(1);
        var result = node.enqueue(STREAM, rid(0), () -> true).toCompletableFuture();
        assertTrue(result.isCancelled());
        assertTrue(spot.calls.isEmpty());
    }

    @Test
    void reportsLeaveNoWaitingEntriesOrSessionKeys() throws ReflectiveOperationException {
        var node = node(1);
        fill(node, LIMIT);
        for (int id = LIMIT; id < 256; id++) {
            if (id % 2 == 0) {
                var request = enqueue(node, id);
                node.sessionEnded(STREAM, rid(id));
                assertTrue(request.isCancelled());
            } else {
                node.sessionEnded(STREAM, rid(id));
            }
            if (id % LIMIT == LIMIT - 1) {
                node.reportOnce().toCompletableFuture().join();
            }
        }
        var index = ZLinkAdmissionQueueNode.class.getDeclaredField("bySession");
        var waiting = ZLinkAdmissionQueueNode.class.getDeclaredField("waiting");
        index.setAccessible(true);
        waiting.setAccessible(true);
        assertTrue(((Map<?, ?>) index.get(node)).isEmpty());
        assertTrue(((Set<?>) waiting.get(node)).isEmpty());
        assertTrue(node.buildReport().endedSessions().isEmpty());
        node.close();
    }

    @Test
    void reportAndAdmitProgressDuringSpotSubmission() {
        var node = node(1);
        node.reportOnce().toCompletableFuture().join();
        spot.reportedEndedSessions.clear();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var submissionClosing = new AtomicBoolean();
        spot.onSubmit =
                () -> {
                    entered.complete(null);
                    release.join();
                };
        var submission =
                CompletableFuture.supplyAsync(
                        () ->
                                node.enqueue(STREAM, rid(0), submissionClosing::get)
                                        .toCompletableFuture());
        try {
            entered.orTimeout(5, TimeUnit.SECONDS).join();
            var control =
                    CompletableFuture.runAsync(
                            () -> {
                                var waitingClosing = new AtomicBoolean();
                                var waiting =
                                        node.enqueue(STREAM, rid(1), waitingClosing::get)
                                                .toCompletableFuture();
                                waitingClosing.set(true);
                                node.sessionEnded(STREAM, rid(1));
                                assertTrue(waiting.isCancelled());
                                submissionClosing.set(true);
                                node.sessionEnded(STREAM, rid(0));
                                assertEquals(1, node.buildReport().endedSessions().size());
                                node.reportOnce().toCompletableFuture().join();
                                node.acquirePermit(STREAM, rid(2)).toCompletableFuture().join();
                            });
            control.orTimeout(5, TimeUnit.SECONDS).join();
            assertEquals(1, spot.admits);
        } finally {
            release.complete(null);
        }
        submission.join();
        assertEquals(1, node.buildReport().endedSessions().size());
        node.reportOnce().toCompletableFuture().join();
        assertTrue(node.buildReport().endedSessions().isEmpty());
        assertEquals(2, spot.reportedEndedSessions.size());
        assertEquals(
                List.of(new ConnectionRef(STREAM, encoded(1))), spot.reportedEndedSessions.get(0));
        assertEquals(
                List.of(new ConnectionRef(STREAM, encoded(0))), spot.reportedEndedSessions.get(1));
        node.close();
    }

    @Test
    void cancelledCallRetainsCapacityUntilSpotCompletion() {
        var node = node(1);
        var results = fill(node, LIMIT + 1);
        assertTrue(results.get(0).cancel(false));
        assertEquals(LIMIT, spot.calls.size());
        spot.reply(0);
        assertEquals(LIMIT + 1, spot.calls.size());
        spot.reply(LIMIT);
        assertTrue(results.get(0).isCancelled());
        assertTrue(results.get(LIMIT).isDone());
        assertEquals(2, results.get(LIMIT).join().delivery().position());
        node.close();
    }

    @Test
    void closeSettlesOutstandingRequestsAndStopsSubmission() {
        var node = node(1);
        var results = fill(node, LIMIT * 2);
        assertTrue(results.get(0).cancel(false));
        assertEquals(LIMIT, spot.calls.size());
        node.close();
        assertTrue(results.stream().allMatch(CompletableFuture::isCancelled));
        assertTrue(enqueue(node, 0).isCancelled());
        for (int i = 0; i < LIMIT; i++) {
            spot.reply(i);
        }
        assertEquals(LIMIT, spot.calls.size());
    }

    @Test
    void failedSubmissionsReleaseCapacity() {
        var node = node(1);
        var results = fill(node, LIMIT + 3);
        spot.failNext = true;
        spot.calls.get(0).reply().completeExceptionally(new IllegalStateException());
        assertTrue(results.get(0).isCompletedExceptionally());
        assertTrue(results.get(LIMIT).isCompletedExceptionally());
        assertEquals(LIMIT + 1, spot.calls.size());
        assertFalse(results.get(LIMIT + 2).isDone());
        spot.reply(LIMIT);
        assertEquals(LIMIT + 2, spot.calls.size());
        spot.reply(LIMIT + 1);
        for (int i = 1; i < LIMIT; i++) {
            spot.reply(i);
        }
        assertTrue(results.stream().allMatch(CompletableFuture::isDone));
        assertEquals(
                2, results.stream().filter(CompletableFuture::isCompletedExceptionally).count());
        assertEquals(2, results.get(LIMIT + 2).join().delivery().position());
        assertEquals(0, spot.inFlight(1));
    }

    private ZLinkAdmissionQueueNode node(int id) {
        return new ZLinkAdmissionQueueNode(
                tickets,
                1,
                new ZLinkAdmissionQueueNode.Identity(rid(id), 1),
                () -> new ZLinkAdmissionQueueNode.OwnerLease("owner", 1),
                () -> 1,
                () -> 0,
                delivery -> {},
                spot,
                () -> 0L);
    }

    private static byte[] rid(int id) {
        return new byte[] {(byte) id};
    }

    private static String encoded(int id) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(rid(id));
    }

    private static CompletableFuture<EnqueueReply> enqueue(ZLinkAdmissionQueueNode node, int id) {
        return node.enqueue(STREAM, rid(id), () -> false).toCompletableFuture();
    }

    private static List<CompletableFuture<EnqueueReply>> fill(
            ZLinkAdmissionQueueNode node, int count) {
        List<CompletableFuture<EnqueueReply>> results = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            results.add(enqueue(node, i));
        }
        return results;
    }

    private record Call(Enqueue request, CompletableFuture<EnqueueReply> reply) {}

    private final class Spot implements ZLinkAdmissionQueueNode.SpotLink {
        final List<Call> calls = Collections.synchronizedList(new ArrayList<>());
        final List<List<ConnectionRef>> reportedEndedSessions =
                Collections.synchronizedList(new ArrayList<>());
        int admits;
        boolean failNext;
        Runnable onSubmit = () -> {};

        long inFlight(int node) {
            return calls.stream()
                    .filter(call -> encoded(node).equals(call.request().connection().nodeRid()))
                    .filter(call -> !call.reply().isDone())
                    .count();
        }

        void reply(int index) {
            Call call = calls.get(index);
            call.reply().complete(state.enqueue(call.request().connection()));
        }

        @Override
        public CompletionStage<EnqueueReply> enqueue(Enqueue request) {
            onSubmit.run();
            if (failNext) {
                failNext = false;
                throw new IllegalStateException();
            }
            var reply = new CompletableFuture<EnqueueReply>();
            calls.add(new Call(request, reply));
            return reply;
        }

        @Override
        public CompletionStage<NodeReportReply> report(NodeReport report) {
            reportedEndedSessions.add(List.copyOf(report.endedSessions()));
            return CompletableFuture.completedFuture(new NodeReportReply(1L, List.of()));
        }

        @Override
        public CompletionStage<AdmitPermitReply> admitPermit(AdmitPermit request) {
            admits++;
            return CompletableFuture.completedFuture(new AdmitPermitReply(true, 1L));
        }

        @Override
        public void releasePermit(ReleasePermit release) {}
    }
}
