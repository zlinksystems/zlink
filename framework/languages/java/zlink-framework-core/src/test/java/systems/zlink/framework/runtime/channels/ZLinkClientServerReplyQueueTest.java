/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/** ClientServer §5.4: where a reply without send space waits, and how its wait ends. */
final class ZLinkClientServerReplyQueueTest {
    private static final Duration IDLE = Duration.ofMillis(250);
    private static final Duration INTERVAL = ZLinkClientServerReplyQueue.RETRY_INTERVAL;
    private static final int LARGE = 64 * 1024;

    @Test
    void replyWithSendSpaceGoesOutAtOnceAndLeavesNoTimer() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");

            assertTrue(fixture.submit(client, "now"));

            assertEquals(List.of("now"), client.delivered);
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(IDLE, fixture.queue.pollTimeout(IDLE));
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void waitingRepliesKeepTheirOrderAndANewReplyDoesNotOvertakeThem() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            assertFalse(fixture.submit(client, "first"));
            assertTrue(fixture.queue.pollTimeout(IDLE).compareTo(INTERVAL) <= 0);
            client.blocked = false;
            int submitted = fixture.router.submits.get();

            assertFalse(fixture.submit(client, "second"));
            assertEquals(submitted, fixture.router.submits.get());

            fixture.pass();
            assertEquals(List.of("first", "second"), client.delivered);
            assertEquals(List.of("first:sent", "second:sent"), fixture.outcomes());
            assertEquals(IDLE, fixture.queue.pollTimeout(IDLE));
        }
    }

    /** A second submit starts while the first one has no result yet. */
    @Test
    void aReplyWaitsForTheResultOfTheSubmitBeforeIt() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.router.duringSubmit =
                    () -> onAnotherThread(() -> fixture.submit(client, "second"));

            fixture.submit(client, "first");
            client.blocked = false;
            fixture.pass();

            assertEquals(List.of("first", "second"), client.delivered);
        }
    }

    /** Neither the second handler nor the receive owner has to wait. */
    @Test
    void aReplyThatComesDuringASubmitGoesOutOnThatThread() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            var wakes = new AtomicInteger();
            fixture.queue.onFirstWaiting(wakes::incrementAndGet);
            fixture.router.duringSubmit =
                    () -> {
                        onAnotherThread(() -> assertFalse(fixture.submit(client, "second")));
                        assertTrue(fixture.jobs.jobMemoryBytes() > 0L);
                        assertFalse(fixture.queue.hasWaiting());
                    };

            assertTrue(fixture.submit(client, "first"));

            assertEquals(List.of("first", "second"), client.delivered);
            assertEquals(List.of("second:sent"), fixture.outcomes());
            assertEquals(0, wakes.get());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void aHandlerDoesNotSubmitForOthersWithoutEnd() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            var wakes = new AtomicInteger();
            fixture.queue.onFirstWaiting(wakes::incrementAndGet);
            var replies = new AtomicInteger();
            int all = 1000;
            // Each submit brings the next reply.
            var next = new Runnable[1];
            next[0] =
                    () -> {
                        if (replies.incrementAndGet() == all) return;
                        fixture.router.duringSubmit = next[0];
                        fixture.submit(client, "other-" + replies.get());
                    };
            fixture.router.duringSubmit = next[0];

            assertTrue(fixture.submit(client, "own"));

            int byTheHandler = client.delivered.size();
            assertTrue(byTheHandler < 100, "the handler submitted " + byTheHandler);
            assertTrue(fixture.queue.hasWaiting());
            assertEquals(1, wakes.get());
            while (fixture.queue.hasWaiting()) fixture.pass();
            assertEquals(all, client.delivered.size());
            assertEquals("other-" + (all - 1), client.delivered.getLast());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
        }
    }

    @Test
    void aStopWaitsForAReplyThatIsLeftToAnotherThread() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            var stopped = new CompletableFuture<CompletionStage<Void>>();
            fixture.router.duringSubmit =
                    () -> {
                        fixture.submit(client, "second");
                        var stop =
                                fixture.queue.finishBy(
                                        System.nanoTime() + TimeUnit.MINUTES.toNanos(1));
                        assertFalse(stop.toCompletableFuture().isDone());
                        stopped.complete(stop);
                    };

            fixture.submit(client, "first");

            stopped.get(5, TimeUnit.SECONDS).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(List.of("first", "second"), client.delivered);
        }
    }

    @Test
    void forcedStopDropsAReplyThatIsLeftToAnotherThread() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            fixture.router.duringSubmit =
                    () -> {
                        fixture.submit(client, "second");
                        onAnotherThread(fixture.queue::abandon);
                    };

            assertTrue(fixture.submit(client, "first"));

            assertEquals(List.of("first"), client.delivered);
            assertEquals(List.of("second:shutdown:drop"), fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void aRecordThatFailsDoesNotHoldTheNextReplies() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first");
            fixture.submit(client, "second");
            client.blocked = false;
            fixture.outcomeFailure = new IllegalStateException("the record failed");

            fixture.pass();
            fixture.outcomeFailure = null;

            assertTrue(fixture.submit(client, "third"));
            assertEquals(List.of("first", "second", "third"), client.delivered);
        }
    }

    @Test
    void blockedClientDoesNotHoldTheRepliesOfAnother() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var blocked = fixture.client("blocked");
            var reading = fixture.client("reading");
            blocked.blocked = true;
            reading.blocked = true;
            fixture.submit(blocked, "blocked");
            fixture.submit(reading, "waited");
            reading.blocked = false;

            fixture.pass();
            assertTrue(fixture.submit(reading, "direct"));

            assertEquals(List.of("waited", "direct"), reading.delivered);
            assertTrue(fixture.queue.hasWaiting());
        }
    }

    @Test
    void aPassSubmitsOnlyWhatWaitedWhenItBegan() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var first = fixture.client("first");
            var busy = fixture.client("busy");
            var last = fixture.client("last");
            for (var client : List.of(first, busy, last)) {
                client.blocked = true;
                fixture.submit(client, "waited");
                client.blocked = false;
            }
            // These replies arrive after the pass began and before it reaches their connection.
            fixture.router.duringSubmit =
                    () -> {
                        fixture.submit(busy, "added-1");
                        fixture.submit(busy, "added-2");
                    };

            fixture.pass();
            assertEquals(List.of("waited"), busy.delivered);
            assertEquals(List.of("waited"), last.delivered);

            fixture.pass();
            assertEquals(List.of("waited", "added-1", "added-2"), busy.delivered);
        }
    }

    @Test
    void sendSpaceIsWatchedOnlyWhileRepliesGoOut() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first");
            fixture.pass();
            int submitted = fixture.router.submits.get();

            // Nothing went out, so a signal that is still set does not start another pass.
            assertFalse(fixture.router.sendReadyEnabled);
            fixture.queue.retry(true);
            assertEquals(submitted, fixture.router.submits.get());
            assertEquals(INTERVAL, fixture.queue.pollTimeout(IDLE));

            fixture.elapse(INTERVAL);
            assertEquals(Duration.ZERO, fixture.queue.pollTimeout(IDLE));
            client.blocked = false;
            fixture.queue.retry(false);
            assertEquals(List.of("first"), client.delivered);
            assertTrue(fixture.router.sendReadyEnabled);

            // A pass made progress, so the signal starts the next one before the interval.
            client.blocked = true;
            fixture.submit(client, "second");
            client.blocked = false;
            fixture.queue.retry(false);
            assertEquals(List.of("first"), client.delivered);
            fixture.queue.retry(true);
            assertEquals(List.of("first", "second"), client.delivered);
        }
    }

    @Test
    void sendSpaceIsWatchedOnlyWhileItCanLetAReplyOut() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "dropped");
            fixture.pass();
            assertFalse(fixture.router.sendReadyEnabled);
            client.disconnected = true;
            fixture.pass();
            assertFalse(fixture.queue.hasWaiting());

            fixture.queue.retry(false);
            assertFalse(fixture.router.sendReadyEnabled);

            var next = fixture.client("next");
            next.blocked = true;
            fixture.submit(next, "first");
            next.blocked = false;
            fixture.pass();
            assertEquals(List.of("first"), next.delivered);
            assertTrue(fixture.router.sendReadyEnabled);

            fixture.queue.retry(true);
            assertFalse(fixture.router.sendReadyEnabled);

            next.blocked = true;
            fixture.submit(next, "second");
            fixture.queue.retry(false);
            assertTrue(fixture.router.sendReadyEnabled);
        }
    }

    @Test
    void aNewConnectionWithTheSameIdDoesNotWaitForTheOldOne() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var old = fixture.client("client");
            old.blocked = true;
            fixture.submit(old, "old-1");
            fixture.submit(old, "old-2");

            var reconnected = fixture.client("client");
            assertTrue(fixture.submit(reconnected, "new"));
            assertEquals(List.of("new"), reconnected.delivered);

            old.disconnected = true;
            fixture.pass();
            assertEquals(List.of(), old.delivered);
            assertEquals(List.of("new"), reconnected.delivered);
            assertEquals(
                    List.of("old-1:stale_target:drop", "old-2:stale_target:drop"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    /** More connections than the sweep keeps, of which only one still exists. */
    @Test
    void endedConnectionsAreForgottenAndALiveOneKeepsItsOrder() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var live = fixture.client("live");
            live.blocked = true;
            fixture.submit(live, "first");
            var gone = fixture.client("gone");
            fixture.router.selected.remove(gone.routingId);
            assertTrue(fixture.isKnown(gone));
            for (int index = 0; index < 100; index++) {
                var next = fixture.client("gone-" + index);
                fixture.router.selected.remove(next.routingId);
            }

            assertTrue(fixture.isKnown(live));
            assertFalse(fixture.isKnown(gone));
        }
    }

    @Test
    void theResultOfTheFirstSubmitEndsAReplyLikeALaterOne() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.refusals.add(SubmitResult.NOT_FOUND);
            assertFalse(fixture.submit(client, "not-found"));
            client.refusals.add(SubmitResult.NOT_CONNECTED);
            assertFalse(fixture.submit(client, "not-connected"));
            client.refusals.add(SubmitResult.TERMINATED);
            assertFalse(fixture.submit(client, "terminated"));

            assertEquals(
                    List.of(
                            "not-found:stale_target:drop",
                            "not-connected:stale_target:drop",
                            "terminated:shutdown:drop"),
                    fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void replyPastItsDeadlineAndGraceBecomesASmallErrorInItsPlace() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "head", null, LARGE);
            fixture.submit(client, "expired", fixture.deadlineIn(Duration.ofSeconds(1)), LARGE);
            fixture.submit(client, "tail", null, LARGE);
            long before = fixture.jobs.jobMemoryBytes();

            fixture.elapse(Duration.ofMillis(2990));
            fixture.pass();
            assertEquals(List.of(), fixture.outcomes());
            assertEquals(before, fixture.jobs.jobMemoryBytes());

            fixture.pass();
            assertEquals(List.of("expired:backpressure:reply_error"), fixture.outcomes());
            long freed = before - fixture.jobs.jobMemoryBytes();
            assertTrue(freed > LARGE * 2L - 4096L, "freed " + freed);
            assertTrue(freed < LARGE * 2L, "the small reply is still counted: " + freed);
            assertEquals(2, fixture.openMessages());

            client.blocked = false;
            fixture.pass();
            assertEquals(List.of("head", "deadline_exceeded:expired", "tail"), client.delivered);
            assertEquals(
                    List.of(
                            "expired:backpressure:reply_error",
                            "head:sent",
                            "expired:replacement-sent",
                            "tail:sent"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void aLateReplyIsSubmittedOnceBeforeItsDeadlineCounts() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            var arrival = fixture.receivedNow();
            String deadline = fixture.deadlineIn(Duration.ofSeconds(1));
            fixture.elapse(Duration.ofSeconds(10));

            assertTrue(fixture.submit(client, "space", deadline, 0, arrival));
            assertEquals(List.of("space"), client.delivered);

            client.blocked = true;
            fixture.submit(client, "no-space", deadline, LARGE, arrival);
            assertEquals(List.of("no-space:backpressure:reply_error"), fixture.outcomes());
            assertTrue(fixture.jobs.jobMemoryBytes() < LARGE);

            // This one cannot be submitted first, so its deadline counts when it enters.
            client.blocked = false;
            fixture.submit(client, "behind", deadline, LARGE, arrival);
            assertEquals("behind:backpressure:reply_error", fixture.outcomes().getLast());
            assertTrue(fixture.jobs.jobMemoryBytes() < LARGE);
            fixture.pass();
            assertEquals(
                    List.of("space", "deadline_exceeded:no-space", "deadline_exceeded:behind"),
                    client.delivered);
        }
    }

    /** The second reply came during a submit that then found no send space. */
    @Test
    void aLateReplyThatIsLeftToAnotherThreadIsReplacedWhenItEnters() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            var arrival = fixture.receivedNow();
            String deadline = fixture.deadlineIn(Duration.ofSeconds(1));
            fixture.elapse(Duration.ofSeconds(4));
            client.blocked = true;
            fixture.router.duringSubmit =
                    () -> {
                        fixture.submit(client, "late", deadline, 0, arrival);
                        assertEquals(List.of("late:backpressure:reply_error"), fixture.outcomes());
                    };

            fixture.submit(client, "first");

            assertEquals(List.of("late:backpressure:reply_error"), fixture.outcomes());
            client.blocked = false;
            fixture.pass();
            assertEquals(List.of("first", "deadline_exceeded:late"), client.delivered);
        }
    }

    @Test
    void aReplyWhoseDeadlinePassesMidPassIsReplacedBeforeItIsSubmitted() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first", null, LARGE);
            fixture.submit(client, "second", fixture.deadlineIn(Duration.ofSeconds(1)), LARGE);
            fixture.elapse(Duration.ofMillis(2990));
            client.blocked = false;
            fixture.router.duringSubmit = () -> fixture.elapse(Duration.ofMillis(20));

            fixture.pass();

            assertEquals(List.of("first", "deadline_exceeded:second"), client.delivered);
            assertEquals(
                    List.of(
                            "first:sent",
                            "second:backpressure:reply_error",
                            "second:replacement-sent"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void aRequestWithoutAUsableDeadlineNeverExpires() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "none", null, 0);
            fixture.submit(client, "unreadable", "tomorrow", 0);
            fixture.submit(client, "past", fixture.deadlineIn(Duration.ofSeconds(-1)), 0);

            fixture.elapse(Duration.ofSeconds(50));
            fixture.pass();
            assertEquals(List.of(), fixture.outcomes());

            client.blocked = false;
            fixture.pass();
            assertEquals(List.of("none", "unreadable", "past"), client.delivered);
        }
    }

    @Test
    void aClockChangeAfterTheRequestArrivedDoesNotMoveItsDeadline() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.queue.refreshArrival();
            var arrival = fixture.receivedNow();
            String deadline = fixture.deadlineIn(Duration.ofSeconds(10));

            fixture.wallMillis.addAndGet(TimeUnit.HOURS.toMillis(1));
            fixture.submit(client, "forward", deadline, 0, arrival);
            fixture.pass();
            assertEquals(List.of(), fixture.outcomes());

            fixture.wallMillis.addAndGet(-TimeUnit.HOURS.toMillis(2));
            fixture.submit(client, "back", deadline, 0, arrival);
            fixture.nanos.addAndGet(TimeUnit.SECONDS.toNanos(12));
            fixture.pass();
            assertEquals(
                    List.of("forward:backpressure:reply_error", "back:backpressure:reply_error"),
                    fixture.outcomes());
        }
    }

    @Test
    void replacedReplyIsDroppedWhenItsConnectionEnds() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "expired", fixture.deadlineIn(Duration.ofSeconds(1)), LARGE);
            fixture.elapse(Duration.ofSeconds(3));
            fixture.pass();
            // It is replaced only once.
            fixture.elapse(Duration.ofSeconds(3));
            fixture.pass();
            client.disconnected = true;

            fixture.pass();

            assertEquals(
                    List.of("expired:backpressure:reply_error", "expired:stale_target:drop"),
                    fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
        }
    }

    @Test
    void replyThatIsTooLargeBecomesRejectedInItsPlace() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.maxMessageSize = 1024;
            assertFalse(fixture.submit(client, "at-once", null, LARGE));
            client.blocked = true;
            fixture.submit(client, "waits");
            fixture.submit(client, "large", null, LARGE);
            fixture.submit(client, "next");
            client.blocked = false;

            fixture.pass();

            assertEquals(
                    List.of("rejected:at-once", "waits", "rejected:large", "next"),
                    client.delivered);
            assertEquals(
                    List.of(
                            "at-once:reply_path_missing:reply_error",
                            "at-once:replacement-sent",
                            "waits:sent",
                            "large:reply_path_missing:reply_error",
                            "large:replacement-sent",
                            "next:sent"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void replyThatCoreCannotTakeBecomesAnInternalFailureAndIsSubmittedUntilItGoesOut() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            // The reply, its replacement, and the replacement in the next pass.
            client.refusals.addAll(
                    List.of(
                            SubmitResult.OUT_OF_MEMORY,
                            SubmitResult.OUT_OF_MEMORY,
                            SubmitResult.INTERNAL_ERROR));

            assertFalse(fixture.submit(client, "refused", null, LARGE));
            assertTrue(fixture.jobs.jobMemoryBytes() < LARGE);
            fixture.submit(client, "next");
            fixture.pass();
            assertEquals(List.of(), client.delivered);
            fixture.pass();

            assertEquals(List.of("internal_failure:refused", "next"), client.delivered);
            assertEquals(
                    List.of(
                            "refused:reply_path_missing:reply_error",
                            "refused:replacement-sent",
                            "next:sent"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void waitingReplyCountsInJobMemoryButNotInTheJobCount() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            int payload = (int) ZLinkClientServerReplyQueueFixture.MEMORY_LIMIT / 2;
            fixture.submit(client, "fills", null, payload);

            assertTrue(fixture.jobs.jobMemoryBytes() >= fixture.jobs.jobMemoryLimitBytes());
            assertEquals(0L, fixture.jobs.queuedApplicationJobs());
            var next = fixture.jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertFalse(next.toCompletableFuture().isDone());

            // The limit does not refuse a reply of a handler that already ran.
            assertFalse(fixture.submit(client, "above", null, payload));

            client.blocked = false;
            fixture.pass();
            assertEquals(List.of("fills", "above"), client.delivered);
            next.toCompletableFuture().join().abandonReservation();
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
        }
    }

    @Test
    void aConnectionThatTakesNoReplyForSixtySecondsIsDisconnected() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture();
                var log = new SevereLog()) {
            var stuck = fixture.client("stuck");
            var other = fixture.client("other");
            stuck.blocked = true;
            fixture.submit(stuck, "first", null, LARGE);
            fixture.elapse(Duration.ofSeconds(30));
            // Neither a later reply nor a replaced one is progress.
            fixture.submit(stuck, "second", fixture.deadlineIn(Duration.ofSeconds(5)), LARGE);
            fixture.elapse(Duration.ofMillis(29_990));
            fixture.pass();
            assertEquals(List.of(), fixture.router.disconnects);
            assertEquals(List.of("second:backpressure:reply_error"), fixture.outcomes());

            fixture.pass();

            assertEquals(List.of(stuck.routingId), fixture.router.disconnects);
            assertEquals(
                    List.of(
                            "second:backpressure:reply_error",
                            "first:stale_target:drop",
                            "second:stale_target:drop"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
            fixture.elapse(Duration.ofSeconds(120));
            fixture.pass();
            assertEquals(1, log.records.size());
            assertTrue(
                    log.records
                            .getFirst()
                            .contains(ZLinkRuntimeEventDispatcher.REPLY_WAIT_STALLED_EVENT),
                    log.records.getFirst());
            assertTrue(log.records.getFirst().contains("stuck"), log.records.getFirst());
            assertTrue(fixture.submit(other, "other"));
            assertTrue(fixture.submit(fixture.client("stuck"), "again"));
        }
    }

    @Test
    void aReplyThatGoesOutStartsTheSixtySecondsAgain() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first");
            fixture.submit(client, "second");
            fixture.elapse(Duration.ofSeconds(50));
            client.blocked = false;
            // Space for one reply.
            fixture.router.duringSubmit =
                    () ->
                            fixture.router.duringSubmit =
                                    () -> {
                                        client.blocked = true;
                                    };
            fixture.pass();
            assertEquals(List.of("first"), client.delivered);

            fixture.elapse(Duration.ofMillis(59_990));
            fixture.pass();
            assertEquals(List.of(), fixture.router.disconnects);
            fixture.pass();
            assertEquals(List.of(client.routingId), fixture.router.disconnects);
        }
    }

    @Test
    void anEmptyQueueDoesNotCountTowardsTheSixtySeconds() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first");
            client.blocked = false;
            fixture.pass();
            fixture.elapse(Duration.ofSeconds(300));

            client.blocked = true;
            fixture.submit(client, "later");
            fixture.elapse(Duration.ofMillis(59_990));
            fixture.pass();
            assertEquals(List.of(), fixture.router.disconnects);
            fixture.pass();
            assertEquals(List.of(client.routingId), fixture.router.disconnects);
        }
    }

    @Test
    void theNewConnectionOfAStuckClientIsNotDisconnected() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture();
                var log = new SevereLog()) {
            var old = fixture.client("client");
            old.blocked = true;
            fixture.submit(old, "old");
            var reconnected = fixture.client("client");

            fixture.elapse(Duration.ofSeconds(60));
            fixture.pass();

            assertEquals(List.of(), fixture.router.disconnects);
            assertEquals(List.of("old:stale_target:drop"), fixture.outcomes());
            assertEquals(List.of(), log.records);
            assertTrue(fixture.submit(reconnected, "new"));
        }
    }

    @Test
    void aDisconnectThatFailedIsTriedAgainAndLoggedOnce() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture();
                var log = new SevereLog()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "stuck");
            fixture.router.disconnectFailure = new IllegalStateException("not now");
            fixture.elapse(Duration.ofSeconds(60));
            fixture.pass();
            assertTrue(fixture.queue.hasWaiting());

            fixture.router.disconnectFailure = null;
            fixture.elapse(Duration.ofSeconds(1));
            fixture.pass();
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(1, log.records.size());
        }
    }

    @Test
    void stopSendsWaitingRepliesUntilItsDeadlineAndThenDropsTheRest() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var reading = fixture.client("reading");
            var blocked = fixture.client("blocked");
            reading.blocked = true;
            blocked.blocked = true;
            fixture.submit(reading, "sent-before-stop");
            fixture.submit(blocked, "dropped");

            var drained =
                    fixture.queue
                            .finishBy(System.nanoTime() + TimeUnit.HOURS.toNanos(1))
                            .toCompletableFuture();
            reading.blocked = false;
            fixture.pass();
            assertEquals(List.of("sent-before-stop"), reading.delivered);
            assertFalse(drained.isDone());

            // An earlier deadline wins, and it has passed.
            fixture.queue.finishBy(System.nanoTime());
            fixture.pass();
            drained.get(5, TimeUnit.SECONDS);
            assertEquals(
                    List.of("sent-before-stop:sent", "dropped:shutdown:drop"), fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());

            // A running handler may still submit an immediate reply (Host relocation §14).
            blocked.blocked = false;
            assertTrue(fixture.submit(blocked, "late"));
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(List.of("late"), blocked.delivered);
            assertEquals(2, fixture.outcomes().size());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void stopWithoutAWaitingReplyDoesNotWaitForItsDeadline() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            fixture.submit(fixture.client("client"), "sent");

            assertTrue(
                    fixture.queue
                            .finishBy(System.nanoTime() + TimeUnit.HOURS.toNanos(1))
                            .toCompletableFuture()
                            .isDone());
        }
    }

    @Test
    void forcedStopLetsTheReplyBeingSubmittedEndOnce() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "submitting");
            fixture.submit(client, "behind");
            fixture.router.duringSubmit =
                    () -> {
                        onAnotherThread(fixture.queue::abandon);
                        client.blocked = false;
                    };

            fixture.pass();

            assertEquals(List.of("submitting"), client.delivered);
            assertEquals(List.of("submitting:sent", "behind:shutdown:drop"), fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    /** The stop runs while the first submit of a reply has no result. */
    @Test
    void forcedStopDropsAReplyWhoseFirstSubmitFindsNoSpace() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.router.duringSubmit = fixture.queue::abandon;

            assertFalse(fixture.submit(client, "submitting"));

            assertFalse(fixture.queue.hasWaiting());
            assertEquals(List.of("submitting:shutdown:drop"), fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void onlyTheFirstWaitingReplyWakesTheOwner() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            var wakes = new AtomicInteger();
            fixture.queue.onFirstWaiting(wakes::incrementAndGet);
            fixture.submit(client, "direct");
            assertEquals(0, wakes.get());

            client.blocked = true;
            fixture.submit(client, "first");
            fixture.submit(client, "second");
            assertEquals(1, wakes.get());

            client.blocked = false;
            fixture.pass();
            client.blocked = true;
            fixture.submit(client, "again");
            assertEquals(2, wakes.get());
        }
    }

    /** Handlers, the owner, a stop and deadlines at once: every reply ends once. */
    @Test
    void concurrentSubmitRetryAndStopEndEveryReplyOnce() throws Exception {
        int handlers = 4;
        int perHandler = 500;
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            // Two handlers share each connection.
            var clients = new ZLinkClientServerReplyQueueFixture.Client[handlers / 2];
            for (int i = 0; i < clients.length; i++) {
                clients[i] = fixture.client("client-" + i);
                clients[i].blocked = i % 2 == 0;
            }
            var arrival = fixture.receivedNow();
            String deadline = fixture.deadlineIn(Duration.ofSeconds(1));
            fixture.elapse(Duration.ofSeconds(10));
            var half = new CountDownLatch(handlers);
            var done = new CompletableFuture<?>[handlers];
            for (int i = 0; i < handlers; i++) {
                int index = i;
                var client = clients[i % clients.length];
                done[i] =
                        CompletableFuture.runAsync(
                                () -> {
                                    for (int n = 0; n < perHandler; n++) {
                                        if (n == perHandler / 2) half.countDown();
                                        if (n % 50 == 0) client.blocked = !client.blocked;
                                        boolean sent =
                                                fixture.submit(
                                                        client,
                                                        index + "-" + n,
                                                        n % 3 == 0 ? deadline : null,
                                                        0,
                                                        arrival);
                                        if (sent) fixture.sentAtOnce.incrementAndGet();
                                    }
                                },
                                command -> Thread.ofPlatform().daemon().start(command));
            }
            var stop =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    half.await();
                                } catch (InterruptedException interrupted) {
                                    throw new AssertionError(interrupted);
                                }
                                fixture.queue.abandon();
                            },
                            command -> Thread.ofPlatform().daemon().start(command));
            var all = CompletableFuture.allOf(done);
            while (!all.isDone() || !stop.isDone() || fixture.queue.hasWaiting()) {
                fixture.pass();
            }
            all.get(1, TimeUnit.SECONDS);

            // Replacing a reply does not end it.
            List<String> ends =
                    fixture.outcomes().stream()
                            .filter(outcome -> !outcome.endsWith(":reply_error"))
                            .map(outcome -> outcome.substring(0, outcome.indexOf(':')))
                            .toList();
            assertEquals(ends.stream().distinct().count(), ends.size(), "a reply ended twice");
            assertEquals(handlers * perHandler, fixture.sentAtOnce.get() + ends.size());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void stopDeadlineDuringATurnStopsTheNextSubmitAndKeepsTheInFlightResult() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first");
            fixture.submit(client, "second");
            client.blocked = false;
            fixture.router.duringSubmit = () -> fixture.queue.stopBy(System.nanoTime());

            fixture.pass();

            assertEquals(List.of("first"), client.delivered);
            assertEquals(List.of("first:sent", "second:shutdown:drop"), fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void hostRelocationSection14ReplyOrder() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            fixture.queue.stopBy(System.nanoTime());

            assertTrue(fixture.submit(client, "after"));
            client.blocked = true;
            assertFalse(fixture.submit(client, "blocked"));
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(List.of("after"), client.delivered);
            assertEquals(List.of("blocked:shutdown:drop"), fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void drainedCompletesOnlyAfterTheLastDroppedReplyIsReleasedAndRecorded() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "last", null, LARGE);
            var drainedBefore =
                    fixture.queue
                            .finishBy(System.nanoTime() + TimeUnit.MINUTES.toNanos(1))
                            .toCompletableFuture();
            var drainedDuring = new CompletableFuture<CompletionStage<Void>>();
            var doneBefore = new CompletableFuture<Boolean>();
            var doneDuring = new CompletableFuture<Boolean>();
            fixture.onFailed =
                    () -> {
                        var concurrent =
                                fixture.queue.finishBy(
                                        System.nanoTime() + TimeUnit.MINUTES.toNanos(1));
                        drainedDuring.complete(concurrent);
                        // Wait for any already-scheduled completion on the teardown executor.
                        var flushed = new CompletableFuture<Void>();
                        ZLinkTeardownExecutor.execute(() -> flushed.complete(null));
                        flushed.orTimeout(5, TimeUnit.SECONDS).join();
                        doneBefore.complete(drainedBefore.isDone());
                        doneDuring.complete(concurrent.toCompletableFuture().isDone());
                    };

            fixture.queue.abandon();

            assertFalse(doneBefore.get(5, TimeUnit.SECONDS));
            assertFalse(doneDuring.get(5, TimeUnit.SECONDS));
            drainedBefore.get(5, TimeUnit.SECONDS);
            drainedDuring.get(5, TimeUnit.SECONDS).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(List.of("last:shutdown:drop"), fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void forcedStopDuringTooLargeSubmitEndsOnceWithoutReplacement() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.maxMessageSize = 1024;
            var stopFinished = new CountDownLatch(1);
            fixture.router.duringSubmit =
                    () -> {
                        onAnotherThread(
                                () -> {
                                    fixture.queue.abandon();
                                    stopFinished.countDown();
                                });
                        await(stopFinished);
                    };

            assertFalse(fixture.submit(client, "large", null, LARGE));

            assertEquals(1, fixture.router.submits.get());
            assertEquals(List.of(), client.delivered);
            assertEquals(List.of("large:shutdown:drop"), fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void stopDeadlineDuringOutOfMemoryRetryEndsOnceAndReturnsMemory() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            assertFalse(fixture.submit(client, "large", null, LARGE));
            assertTrue(fixture.jobs.jobMemoryBytes() > 0L);
            client.blocked = false;
            client.refusals.add(SubmitResult.OUT_OF_MEMORY);
            var stopFinished = new CountDownLatch(1);
            fixture.router.duringSubmit =
                    () -> {
                        onAnotherThread(
                                () -> {
                                    fixture.queue.stopBy(System.nanoTime());
                                    stopFinished.countDown();
                                });
                        await(stopFinished);
                    };

            fixture.pass();

            assertEquals(2, fixture.router.submits.get());
            assertEquals(List.of(), client.delivered);
            assertEquals(List.of("large:shutdown:drop"), fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void aStopWhileTheErrorReplyIsMadeSubmitsNothingMore() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.maxMessageSize = 1024;
            fixture.onFailed = () -> onAnotherThread(fixture.queue::abandon);

            assertFalse(fixture.submit(client, "large", null, LARGE));

            assertEquals(1, fixture.router.submits.get());
            assertEquals(List.of(), client.delivered);
            assertEquals(
                    List.of("large:reply_path_missing:reply_error", "large:shutdown:drop"),
                    fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void aStopWhileAnExpiredReplyIsReplacedMidPassSubmitsNothingMore() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "head");
            fixture.submit(client, "expired", fixture.deadlineIn(Duration.ofMillis(10)), 16);
            client.blocked = false;
            fixture.elapse(Duration.ofMillis(2000));
            int before = fixture.router.submits.get();
            fixture.router.duringSubmit = () -> fixture.elapse(Duration.ofMillis(20));
            fixture.onFailed = () -> onAnotherThread(fixture.queue::abandon);

            fixture.pass();

            assertEquals(before + 1, fixture.router.submits.get());
            assertEquals(List.of("head"), client.delivered);
            assertEquals(
                    List.of(
                            "head:sent",
                            "expired:backpressure:reply_error",
                            "expired:shutdown:drop"),
                    fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void stopDuringAcceptedReplacementSubmitKeepsSentResult() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.maxMessageSize = 1024;
            var stopFinished = new CountDownLatch(1);
            fixture.router.duringSubmit =
                    () ->
                            fixture.router.duringSubmit =
                                    () -> {
                                        onAnotherThread(
                                                () -> {
                                                    fixture.queue.stopBy(System.nanoTime());
                                                    stopFinished.countDown();
                                                });
                                        await(stopFinished);
                                    };

            assertFalse(fixture.submit(client, "large", null, LARGE));

            assertEquals(2, fixture.router.submits.get());
            assertEquals(List.of("rejected:large"), client.delivered);
            assertEquals(
                    List.of("large:reply_path_missing:reply_error", "large:replacement-sent"),
                    fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void stopDuringRefusedReplacementSubmitDoesNotSubmitAgain() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.maxMessageSize = 1024;
            var stopFinished = new CountDownLatch(1);
            fixture.router.duringSubmit =
                    () ->
                            fixture.router.duringSubmit =
                                    () -> {
                                        client.refusals.add(SubmitResult.OUT_OF_MEMORY);
                                        onAnotherThread(
                                                () -> {
                                                    fixture.queue.abandon();
                                                    stopFinished.countDown();
                                                });
                                        await(stopFinished);
                                    };

            assertFalse(fixture.submit(client, "large", null, LARGE));

            assertEquals(2, fixture.router.submits.get());
            assertEquals(List.of(), client.delivered);
            assertEquals(
                    List.of("large:reply_path_missing:reply_error", "large:shutdown:drop"),
                    fixture.outcomes());
            assertFalse(fixture.queue.hasWaiting());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    @Test
    void replaceFailureMidPassKeepsTheReplyAtTheFrontUntilTheNextInterval() throws Exception {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first", null, LARGE);
            fixture.submitWithUnreplaceableHeader(
                    client, "second", fixture.deadlineIn(Duration.ofSeconds(1)), LARGE);
            fixture.elapse(Duration.ofMillis(2990));
            client.blocked = false;
            var expiredMidPass = new CountDownLatch(1);
            fixture.router.duringSubmit =
                    () -> {
                        fixture.elapse(Duration.ofMillis(20));
                        expiredMidPass.countDown();
                    };

            fixture.pass();
            assertTrue(expiredMidPass.await(5, TimeUnit.SECONDS));

            assertEquals(List.of("first"), client.delivered);
            assertEquals(List.of("first:sent"), fixture.outcomes());
            assertTrue(fixture.queue.hasWaiting());
            assertEquals(1, fixture.openMessages());
            assertTrue(fixture.jobs.jobMemoryBytes() > 0L);
            int submitsAfterPass = fixture.router.submits.get();
            assertEquals(2, submitsAfterPass);

            // A send-space signal before the next interval does not spin.
            assertFalse(fixture.router.sendReadyEnabled);
            assertEquals(INTERVAL, fixture.queue.pollTimeout(IDLE));
            fixture.queue.retry(true);
            assertEquals(submitsAfterPass, fixture.router.submits.get());

            // A later reply cannot overtake the preserved head, and the next pass stays consistent.
            fixture.submit(client, "third");
            fixture.pass();
            assertEquals(submitsAfterPass, fixture.router.submits.get());
            assertEquals(List.of("first"), client.delivered);
            assertTrue(fixture.queue.hasWaiting());
            assertEquals(2, fixture.openMessages());

            fixture.queue.abandon();
            assertEquals(
                    List.of("first:sent", "second:shutdown:drop", "third:shutdown:drop"),
                    fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    /** Runs the action to its end while the calling thread is inside a submit. */
    static void onAnotherThread(Runnable action) {
        var run = CompletableFuture.runAsync(action, Thread.ofPlatform().daemon()::start);
        run.orTimeout(5, TimeUnit.SECONDS).join();
    }

    private static final class SevereLog extends Handler implements AutoCloseable {
        final List<String> records = new CopyOnWriteArrayList<>();
        private final Logger logger = Logger.getLogger("systems.zlink.framework.runtime");

        SevereLog() {
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel() == Level.SEVERE
                    && record.getMessage()
                            .contains(ZLinkRuntimeEventDispatcher.REPLY_WAIT_STALLED_EVENT)) {
                records.add(record.getMessage());
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
