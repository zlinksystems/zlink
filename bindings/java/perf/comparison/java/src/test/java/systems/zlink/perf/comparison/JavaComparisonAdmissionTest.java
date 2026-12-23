/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.perf.comparison.Comparison.EchoRequest;
import systems.zlink.perf.comparison.Comparison.StreamRequest;

final class JavaComparisonAdmissionTest {
    /** For what must happen. */
    private static final Duration ARRIVAL = Duration.ofSeconds(5);

    @Test
    void streamWaitsUntilAdmissionCompletesAndOtherStreamAdvances() throws Exception {
        String cell = "stream-clientserver-comparison/1024/admission";
        String payload = "AQID";
        StreamRequest[] requests = {
            Comparison.streamRequest("run", cell, 0, "clock", payload),
            Comparison.streamRequest("run", cell, 1, "clock", payload),
        };
        long[] sequences = new long[2];
        AtomicLong now = new AtomicLong(100L);
        List<FakePending> submissions = new ArrayList<>();
        AtomicInteger waitCalls = new AtomicInteger();

        JavaComparison.Window window =
                JavaComparison.runWindow(
                        cell,
                        "measured",
                        100L,
                        200L,
                        Duration.ofSeconds(1),
                        0L,
                        requests,
                        sequences,
                        (body, timeout) -> {
                            EchoRequest decoded = readRequest(body);
                            var sub = new FakePending(decoded);
                            submissions.add(sub);
                            return new JavaComparison.PendingOperation(sub.admitted, sub.reply);
                        },
                        (wait, deadline) -> {
                            int step = waitCalls.incrementAndGet();
                            if (step == 1) {
                                // Stream 0 is still blocked on admission; stream 1 already admitted.
                                assertEquals(2, submissions.size());
                                assertEquals(0, submissions.get(0).request.clientId());
                                assertEquals(1, submissions.get(1).request.clientId());
                                now.set(120L);
                                submissions.get(1).admitted.complete(null);
                            } else if (step == 2) {
                                // Only stream 1 should have issued a second request.
                                assertEquals(3, submissions.size());
                                assertEquals(1, submissions.get(2).request.clientId());
                                assertEquals("2", submissions.get(2).request.sequence());
                                now.set(140L);
                                submissions.get(0).admitted.complete(null);
                            } else if (step == 3) {
                                // After stream 0 admission completes, stream 0 issues sequence 2.
                                assertEquals(4, submissions.size());
                                assertEquals(0, submissions.get(3).request.clientId());
                                assertEquals("2", submissions.get(3).request.sequence());
                                now.set(200L);
                                for (FakePending sub : submissions) {
                                    sub.admitted.complete(null);
                                    sub.reply.complete(
                                            List.of(
                                                    encodeReply(
                                                            sub.request,
                                                            Long.toString(now.get()))));
                                }
                            } else {
                                throw new AssertionError("unexpected wait step " + step);
                            }
                        },
                        now::get);

        assertEquals(4L, window.submitted());
        assertEquals(0L, window.completed());
        assertEquals(4, window.peak());
        assertEquals("4", window.inflight().metrics().get("load.inflight.max"));
        assertTrue((Double) window.inflight().metrics().get("load.inflight.mean") > 0.0);
    }

    @Test
    void repliesAreTakenWhileRequestsAreStillAdmittedAtOnce() throws Exception {
        // Every request is admitted at once, so a stream is always ready. Replies complete only in
        // the poller, as they do with a real socket.
        String cell = "stream-clientserver-comparison/1024/request-poll";
        int streams = 10;
        long end = 1_000L;
        AtomicLong now = new AtomicLong();
        AtomicInteger polls = new AtomicInteger();
        List<FakePending> unanswered = new ArrayList<>();
        JavaComparison.Window window =
                JavaComparison.runWindow(
                        cell,
                        "measured",
                        0L,
                        end,
                        Duration.ofSeconds(1),
                        0L,
                        streamRequests(cell, streams),
                        new long[streams],
                        (body, timeout) -> {
                            now.incrementAndGet();
                            var sub = new FakePending(readRequest(body));
                            sub.admitted.complete(null);
                            unanswered.add(sub);
                            return new JavaComparison.PendingOperation(sub.admitted, sub.reply);
                        },
                        (wait, deadline) -> {
                            polls.incrementAndGet();
                            for (FakePending sub : unanswered)
                                sub.reply.complete(List.of(encodeReply(sub.request, "123")));
                            unanswered.clear();
                        },
                        now::get);

        assertEquals(end, window.submitted());
        assertTrue(
                window.completed() > 0,
                window.completed() + " replies taken before the window ended");
        long limit = window.submitted() / streams + 5;
        assertTrue(polls.get() <= limit, polls.get() + " polls, limit " + limit);
    }

    @Test
    void aLateSendAdmissionIsTakenWhileOtherStreamsKeepSending() throws Exception {
        String cell = "stream-clientserver-comparison/1024/send-poll";
        int streams = 10;
        AtomicLong now = new AtomicLong();
        AtomicInteger polls = new AtomicInteger();
        long[] sequences = new long[streams];
        CompletableFuture<Void> late = new CompletableFuture<>();
        JavaComparison.Window window =
                JavaComparison.runWindow(
                        cell,
                        "measured",
                        0L,
                        1_000L,
                        Duration.ofSeconds(1),
                        0L,
                        streamRequests(cell, streams),
                        sequences,
                        (body, timeout) ->
                                new JavaComparison.PendingOperation(
                                        now.getAndIncrement() == 0
                                                ? late
                                                : CompletableFuture.completedFuture(null),
                                        null),
                        (wait, deadline) -> {
                            polls.incrementAndGet();
                            late.complete(null);
                        },
                        now::get);

        assertTrue(sequences[0] > 1, "stream 0 sent " + sequences[0] + " times");
        long limit = window.submitted() / streams + 5;
        assertTrue(polls.get() <= limit, polls.get() + " polls, limit " + limit);
    }

    @Test
    void sendCountsACompletionBeforeItsStreamSendsAgain() throws Exception {
        // Admissions complete on another thread while the loop submits, as they do with a real socket.
        // One stream has at most one send in flight, so the peak can never pass the stream count.
        String cell = "stream-clientserver-comparison/1024/send-peak";
        int streams = 64;
        StreamRequest[] requests = streamRequests(cell, streams);
        try (var completer = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 5; round++) {
                // Counted here, apart from the runner: submitted but not yet admitted.
                AtomicInteger outstanding = new AtomicInteger();
                AtomicInteger outstandingPeak = new AtomicInteger();
                AtomicInteger issued = new AtomicInteger();
                long start = System.nanoTime();
                long end = start + ARRIVAL.toNanos();
                long earliestEnd = start + Duration.ofMillis(200).toNanos();
                JavaComparison.Window window =
                        JavaComparison.runWindow(
                                cell,
                                "measured",
                                start,
                                end,
                                Duration.ofSeconds(5),
                                0L,
                                requests,
                                new long[streams],
                                (body, timeout) -> {
                                    issued.incrementAndGet();
                                    outstandingPeak.accumulateAndGet(
                                            outstanding.incrementAndGet(), Math::max);
                                    return new JavaComparison.PendingOperation(
                                            CompletableFuture.runAsync(
                                                    outstanding::decrementAndGet, completer),
                                            null);
                                },
                                (wait, deadline) -> Thread.onSpinWait(),
                                () -> {
                                    long now = System.nanoTime();
                                    return now >= earliestEnd && issued.get() > streams ? end : now;
                                });
                assertTrue(window.submitted() > streams, "the window must reuse its streams");
                assertTrue(
                        outstandingPeak.get() <= streams,
                        "really outstanding " + outstandingPeak.get() + " of " + streams);
                assertEquals(0, outstanding.get());
                assertTrue(
                        window.peak() <= streams,
                        "peak " + window.peak() + " passed " + streams + " streams");
                assertTrue(window.inflight().peak() <= streams);
            }
        }
    }

    @Test
    void admissionAndReplyFailureStopsWindowWithSingleFailure() {
        String cell = "stream-clientserver-comparison/1024/failure";
        StreamRequest[] requests = {Comparison.streamRequest("run", cell, 0, "clock", "AQID")};
        long[] sequences = new long[1];
        IllegalStateException replyError = new IllegalStateException("reply boom");
        IllegalStateException admissionError = new IllegalStateException("admission boom");

        CompletionException thrown =
                assertThrows(
                        CompletionException.class,
                        () ->
                                JavaComparison.runWindow(
                                        cell,
                                        "measured",
                                        100L,
                                        200L,
                                        Duration.ofSeconds(1),
                                        0L,
                                        requests,
                                        sequences,
                                        (body, timeout) -> {
                                            var sub = new FakePending(readRequest(body));
                                            sub.admitted.completeExceptionally(admissionError);
                                            sub.reply.completeExceptionally(replyError);
                                            return new JavaComparison.PendingOperation(
                                                    sub.admitted, sub.reply);
                                        },
                                        (wait, deadline) ->
                                                assertEquals(
                                                        Duration.ZERO,
                                                        wait,
                                                        "should not wait after fail"),
                                        () -> 110L));
        assertEquals(replyError, thrown.getCause());
        assertEquals(1L, sequences[0]);
    }

    @Test
    void everyStreamSubmitsWhenSendAdmitsImmediately() throws Exception {
        String cell = "stream-clientserver-comparison/1024/send-fairness";
        int streams = 1_000;
        StreamRequest[] requests = streamRequests(cell, streams);
        long[] sequences = new long[streams];
        CompletableFuture<Void> admitted = CompletableFuture.completedFuture(null);
        long start = System.nanoTime();
        long end = start + ARRIVAL.toNanos();
        JavaComparison.runWindow(
                cell,
                "measured",
                start,
                end,
                Duration.ofSeconds(5),
                0L,
                requests,
                sequences,
                (body, timeout) -> new JavaComparison.PendingOperation(admitted, null),
                (wait, deadline) -> Thread.onSpinWait(),
                untilEveryStreamSubmits(sequences, end));

        int zeroStreams = 0;
        for (long count : sequences) {
            if (count == 0L) zeroStreams++;
        }
        assertEquals(0, zeroStreams, zeroStreams + " of " + streams + " streams never submitted");
    }

    @Test
    void everyStreamSubmitsWhenRequestCompletesImmediately() throws Exception {
        String cell = "stream-clientserver-comparison/1024/request-fairness";
        int streams = 1_000;
        StreamRequest[] requests = streamRequests(cell, streams);
        long[] sequences = new long[streams];
        CompletableFuture<Void> admitted = CompletableFuture.completedFuture(null);
        long start = System.nanoTime();
        long end = start + ARRIVAL.toNanos();
        JavaComparison.runWindow(
                cell,
                "measured",
                start,
                end,
                Duration.ofSeconds(5),
                0L,
                requests,
                sequences,
                (body, timeout) -> {
                    EchoRequest decoded = readRequest(body);
                    return new JavaComparison.PendingOperation(
                            admitted,
                            CompletableFuture.completedFuture(
                                    List.of(encodeReply(decoded, "123"))));
                },
                (wait, deadline) -> Thread.onSpinWait(),
                untilEveryStreamSubmits(sequences, end));

        int zeroStreams = 0;
        for (long count : sequences) {
            if (count == 0L) zeroStreams++;
        }
        assertEquals(0, zeroStreams, zeroStreams + " of " + streams + " streams never submitted");
    }

    private static StreamRequest[] streamRequests(String cell, int streams) {
        StreamRequest[] requests = new StreamRequest[streams];
        for (int stream = 0; stream < streams; stream++) {
            requests[stream] = Comparison.streamRequest("run", cell, stream, "clock", "AQID");
        }
        return requests;
    }

    /** A clock that ends the window as soon as every stream has submitted. */
    private static LongSupplier untilEveryStreamSubmits(long[] sequences, long end) {
        return () ->
                Arrays.stream(sequences).allMatch(count -> count > 0) ? end : System.nanoTime();
    }

    private static EchoRequest readRequest(byte[] body) {
        try {
            return Comparison.JSON.readValue(body, EchoRequest.class);
        } catch (Exception error) {
            throw new RuntimeException(error);
        }
    }

    private static Message encodeReply(EchoRequest request, String ticks) {
        try {
            return Message.from(
                    Comparison.JSON.writeValueAsBytes(request.reply(ticks, "test-clock")));
        } catch (Exception error) {
            throw new RuntimeException(error);
        }
    }

    private static final class FakePending {
        final EchoRequest request;
        final CompletableFuture<Void> admitted = new CompletableFuture<>();
        final CompletableFuture<List<Message>> reply = new CompletableFuture<>();

        FakePending(EchoRequest request) {
            this.request = request;
        }
    }
}
