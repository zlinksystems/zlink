package systems.zlink.perf.multi;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.perf.PerfErrno;
import systems.zlink.contracts.sockets.SubmitResult;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PerfMultiRoutedReplyQueueTest {
    private static PerfMultiRoutedReplyQueue<Integer> queue(
            PerfMultiRoutedReplyQueue.Submitter<Integer> submitter,
            List<Integer> released) {
        return new PerfMultiRoutedReplyQueue<>(submitter, released::add,
            cause -> false);
    }

    @Test
    void onlyARejectionWithoutAdmissionStopsNewReads() {
        var first = new CompletableFuture<Void>();
        var attempts = new ArrayList<Integer>();
        var replies = queue(reply -> {
            attempts.add(reply);
            if (reply == 1) {
                return backpressured(first);
            }
            if (attempts.size() == 2) {
                throw new ZlinkSubmitException(SubmitResult.BACKPRESSURED, PerfErrno.EAGAIN);
            }
            return ok();
        }, new ArrayList<>());
        int received = 0;
        while (received < 50_000 && !replies.reservationFull()) {
            replies.submit(++received);
        }
        assertEquals(2, received, "stop reading at the first unreserved reply");
        assertTrue(replies.reservationFull());
        assertEquals(2, replies.pendingCount());
        assertEquals(List.of(1, 2), attempts);
        assertFalse(replies.hasFailure());
        replies.resume();
        assertEquals(List.of(1, 2), attempts);
        first.complete(null);
        replies.resume();
        assertFalse(replies.reservationFull());
        assertFalse(replies.submit(3));
        assertTrue(replies.drain(Duration.ofSeconds(1), ignored -> { }));
        assertEquals(List.of(1, 2, 2, 3), attempts);
        assertEquals(0, replies.pendingCount());
    }

    @Test
    void ignorableFailureDropsOnlyThatReply() {
        List<Integer> submitted = new ArrayList<>();
        List<Integer> released = new ArrayList<>();
        RuntimeException stale = new RuntimeException("stale route");
        var replies = new PerfMultiRoutedReplyQueue<Integer>(reply -> {
            submitted.add(reply);
            if (reply == 1) {
                throw stale;
            }
            return ok();
        }, released::add, cause -> cause == stale);

        replies.submit(1);
        replies.submit(2);
        assertEquals(List.of(1, 2), submitted,
            "a dropped reply must not stop submissions");
        assertEquals(List.of(1), released,
            "the dropped reply is released exactly once");
        assertNull(replies.failure());
        assertTrue(replies.drain(Duration.ofMillis(20), ignored -> { }));
    }

    @Test
    void terminalAdmissionFailureStopsRetryAndReleasesTheUnreservedReplyOnClose() {
        RuntimeException terminal = new RuntimeException("terminal");
        var admitted = new CompletableFuture<Void>();
        List<Integer> submitted = new ArrayList<>();
        List<Integer> released = new ArrayList<>();
        var replies = queue(reply -> {
            submitted.add(reply);
            if (reply == 1) {
                return backpressured(admitted);
            }
            throw new ZlinkSubmitException(SubmitResult.BACKPRESSURED, PerfErrno.EAGAIN);
        }, released);

        assertFalse(replies.submit(1));
        assertTrue(replies.submit(2));
        admitted.completeExceptionally(terminal);
        assertFalse(replies.drain(Duration.ofMillis(20), ignored -> { }));
        assertEquals(List.of(1, 2), submitted);
        assertSame(terminal, replies.failure());
        replies.close();
        assertEquals(List.of(2), released);
    }

    @Test
    void drainRunsCompletionPollerUntilBackpressureSettles() {
        CompletableFuture<Void> stage = new CompletableFuture<>();
        var replies = queue(reply -> backpressured(stage), new ArrayList<>());
        replies.submit(1);
        assertFalse(replies.drain(Duration.ofMillis(20), ignored -> { }),
            "an unadmitted reply must not be reported as drained");
        assertFalse(replies.hasFailure());
        int[] pollTurns = {0};

        assertTrue(replies.drain(Duration.ofSeconds(1), timeoutMillis -> {
            pollTurns[0]++;
            stage.complete(null);
        }));

        assertEquals(1, pollTurns[0]);
        assertFalse(replies.sending());
    }

    private static SendSubmission ok() {
        return new SendSubmission() {
            @Override
            public SubmitResult result() {
                return SubmitResult.OK;
            }

            @Override
            public java.util.concurrent.CompletionStage<Void> admitted() {
                throw new AssertionError("OK admission stage was inspected");
            }
        };
    }

    private static SendSubmission backpressured(
            CompletableFuture<Void> admitted) {
        return submission(SubmitResult.BACKPRESSURED, admitted);
    }

    private static SendSubmission submission(
            SubmitResult result, CompletableFuture<Void> admitted) {
        return new SendSubmission() {
            @Override
            public SubmitResult result() {
                return result;
            }

            @Override
            public java.util.concurrent.CompletionStage<Void> admitted() {
                return admitted;
            }
        };
    }
}
