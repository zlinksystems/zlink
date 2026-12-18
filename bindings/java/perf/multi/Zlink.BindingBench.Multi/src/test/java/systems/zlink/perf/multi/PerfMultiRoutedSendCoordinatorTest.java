package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.PairSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfUtil;

class PerfMultiRoutedSendCoordinatorTest {
    @Test
    void pacedReceiveTurnChecksTheScheduleAfterEvery64Replies() {
        AtomicInteger checks = new AtomicInteger();
        var turn = new PerfMultiRoutedSendCoordinator.PacedReplyTurn(checks::incrementAndGet);
        for (int reply = 1; reply <= 128; reply++) {
            turn.run();
            assertEquals(reply / 64, checks.get(), "reply " + reply);
        }
    }

    @Test
    void pacedPollerTurnSubmitsDueSendsAfterReplies64And128() {
        var config = PerfUtil.parseMultiArgs(new String[]{
            "--multi-client", "DEALER_ROUTER_SENDSEND", "tcp", "64"
        });
        var metrics = new PerfUtil.Metrics(config);
        var replies = new PerfMultiRoutedReplyMetrics(metrics, config.size(), 0,
            TimeUnit.SECONDS.toNanos(1));
        var schedule = dueSchedule();
        replies.startPaced(schedule.epoch());
        RuntimeException turnFinished = new IllegalStateException("receive turn finished");
        AtomicInteger submissions = new AtomicInteger();
        AtomicInteger admittedReads = new AtomicInteger();
        int[] received = {0};
        int[] beforeTurn = {0};

        try (Context context = Zlink.createContext();
             PairSocket receiver = context.createPairSocket();
             PairSocket peer = context.createPairSocket();
             PerfSocketPollSet pollSet = readyPollSet(receiver, peer);
             Message payload = PerfUtil.payloadTemplate(config.size());
             Message tail = PerfUtil.measurementPartCount() == 2 ? PerfUtil.measurementTail() : null;
             Received reply = new Received((RoutingId) null, tail == null
                 ? new Message[]{payload} : new Message[]{payload, tail})) {
            PerfUtil.writePayload(payload, config.size(), (byte) PerfUtil.PHASE_LATENCY,
                System.nanoTime());
            var drainer = PerfMultiRoutedClient.replyDrainer(reply, (index, envelope) -> {
                if (received[0] == 0) {
                    beforeTurn[0] = submissions.get();
                }
                assertEquals(received[0] / 64 * 64, submissions.get() - beforeTurn[0],
                    "due sends after receiving " + received[0] + " replies");
                if (received[0] == 128) {
                    return false;
                }
                received[0]++;
                return true;
            }, replies, false);

            var failure = assertThrows(IllegalStateException.class,
                () -> PerfMultiRoutedSendCoordinator.run(1, Long.MAX_VALUE, pollSet,
                    index -> {
                        submissions.incrementAndGet();
                        return okSubmission(admittedReads);
                    }, (index, draining, onReply) -> {
                        assertEquals(128, drainer.drain(index, draining, onReply));
                        throw turnFinished;
                    }, () -> System.nanoTime() + TimeUnit.SECONDS.toNanos(1), "test paced receive turn", schedule));
            assertSame(turnFinished, failure);
            assertEquals(128, received[0]);
        }
    }

    @Test
    void dealerEchoCannotCarryARoutingId() {
        var config = PerfUtil.parseMultiArgs(new String[]{
            "--multi-client", "DEALER_ROUTER_SENDSEND", "tcp", "64"
        });
        var metrics = new PerfUtil.Metrics(config);
        var replies = new PerfMultiRoutedReplyMetrics(metrics, 64, Long.MAX_VALUE, 1);
        try (Message payload = PerfUtil.payloadTemplate(64);
             Message tail = PerfUtil.measurementPartCount() == 2 ? PerfUtil.measurementTail() : null;
             Received reply = new Received(RoutingId.from("unexpected"), tail == null
                 ? new Message[]{payload} : new Message[]{payload, tail})) {
            AtomicInteger attempts = new AtomicInteger();
            var drainer = PerfMultiRoutedClient.replyDrainer(reply,
                (index, envelope) -> attempts.getAndIncrement() == 0, replies, false);
            assertThrows(IllegalStateException.class, () -> drainer.drain(0, false, null));
        }
    }

    @Test
    void activeDiagnosticsExcludeAdmissionsCompletedInDrain() {
        CompletableFuture<Void> pending = new CompletableFuture<>();
        AtomicInteger submissions = new AtomicInteger();
        AtomicInteger admittedReads = new AtomicInteger();
        int[] drainTurns = {0};

        try (Context context = Zlink.createContext();
             PairSocket receiver = context.createPairSocket();
             PairSocket peer = context.createPairSocket();
             PerfSocketPollSet pollSet = readyPollSet(receiver, peer)) {
            long phaseEnd = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200);
            var stats = PerfMultiRoutedSendCoordinator.run(1, phaseEnd, pollSet,
                index -> submissions.getAndIncrement() == 0
                    ? okSubmission(admittedReads) : backpressuredSubmission(pending),
                (index, draining, onReply) -> {
                    if (!draining) {
                        return 0;
                    }
                    if (++drainTurns[0] == 1) {
                        pending.complete(null);
                        return 0;
                    }
                    return 1;
                }, () -> System.nanoTime() + TimeUnit.SECONDS.toNanos(1), "test active admissions", null);

            assertEquals(2, submissions.get());
            assertTrue(pending.isDone(), "the drain completed the pending admission");
            assertEquals(3, drainTurns[0], "both admissions are owed a reply");
            assertEquals(1, stats.admittedCount(), "only the in-phase admission is reported");
        }
    }

    @Test
    void pacedSendersTakeOneBurstEachPerPass() {
        List<Integer> order = new ArrayList<>();
        AtomicInteger admittedReads = new AtomicInteger();
        var coordinator = new PerfMultiRoutedSendCoordinator.BackpressureCoordinator(
            2, Long.MAX_VALUE, index -> {
                order.add(index);
                return okSubmission(admittedReads);
            }, dueSchedule());

        assertTrue(coordinator.submitRound());
        assertEquals(128, order.size());
        assertEquals(Collections.nCopies(64, 0), order.subList(0, 64));
        assertEquals(Collections.nCopies(64, 1), order.subList(64, 128));
    }

    @Test
    void pacedRotationAdvancesAfterBackpressureEvenIfAdmissionCompletesInline() {
        List<Integer> order = new ArrayList<>();
        AtomicInteger admittedReads = new AtomicInteger();
        var coordinator = new PerfMultiRoutedSendCoordinator.BackpressureCoordinator(
            2, Long.MAX_VALUE, index -> {
                order.add(index);
                return order.size() == 5
                    ? backpressuredSubmission(CompletableFuture.completedFuture(null))
                    : okSubmission(admittedReads);
            }, dueSchedule());

        assertTrue(coordinator.submitRound());
        assertEquals(69, order.size());
        assertEquals(Collections.nCopies(5, 0), order.subList(0, 5));
        assertEquals(Collections.nCopies(64, 1), order.subList(5, 69));
        assertEquals(0, coordinator.pendingCount());
    }

    @Test
    void blockedSenderLeavesTheFirstTickForAnotherSocket() {
        var pending = new CompletableFuture<Void>();
        var schedule = new PerfMultiPacing.Schedule(System.nanoTime(), 0.01);
        var coordinator = new PerfMultiRoutedSendCoordinator.BackpressureCoordinator(
            2, Long.MAX_VALUE, index -> index == 0 ? backpressuredSubmission(pending)
                : okSubmission(new AtomicInteger()), schedule);
        assertTrue(coordinator.submitRound());
        assertEquals(1, coordinator.admittedCount());
        pending.complete(null);
        assertEquals(2, coordinator.admittedCount());
    }

    @Test
    void okImmediatelyKeepsSocketAvailableWithoutReadingAdmissionStage() {
        List<Integer> order = new ArrayList<>();
        AtomicReferenceArray<CompletableFuture<Void>> pending =
            new AtomicReferenceArray<>(3);
        AtomicInteger admittedReads = new AtomicInteger();
        int[] submissions = new int[3];
        var coordinator = coordinator(3, index -> {
            order.add(index);
            if (++submissions[index] == 1) {
                return okSubmission(admittedReads);
            }
            CompletableFuture<Void> stage = new CompletableFuture<>();
            pending.set(index, stage);
            return backpressuredSubmission(stage);
        });

        assertTrue(coordinator.submitRound());
        assertEquals(List.of(0, 0, 1, 1, 2, 2), order);
        assertEquals(0, admittedReads.get(),
            "OK must not inspect or await admitted()");
        assertFalse(coordinator.submitRound(),
            "only BACKPRESSURED sockets become unavailable");

        for (int index = 0; index < 3; index++) {
            pending.get(index).complete(null);
        }
        order.clear();
        assertFalse(coordinator.submitRound());
        assertEquals(List.of(0, 1, 2), order);
    }

    @Test
    void admissionCompletionOnlyPublishesReadinessToCoordinatorThread()
        throws Exception {
        Thread callerThread = Thread.currentThread();
        List<Thread> submitThreads = new ArrayList<>();
        List<CompletableFuture<Void>> stages = new ArrayList<>();
        var coordinator = coordinator(1, index -> {
            submitThreads.add(Thread.currentThread());
            CompletableFuture<Void> stage = new CompletableFuture<>();
            stages.add(stage);
            return backpressuredSubmission(stage);
        });

        assertFalse(coordinator.submitRound());
        Thread completionThread = new Thread(() -> stages.get(0).complete(null),
            "test-admission-completion");
        completionThread.start();
        completionThread.join();

        assertFalse(coordinator.submitRound());
        assertEquals(List.of(callerThread, callerThread), submitThreads,
            "completion threads must never submit directly");
    }

    @Test
    void backpressureOnOneSocketDoesNotStopOtherSockets() {
        CompletableFuture<Void> blocked = new CompletableFuture<>();
        AtomicInteger admittedReads = new AtomicInteger();
        int[] submissions = new int[2];
        var coordinator = coordinator(2, index -> {
            submissions[index]++;
            return index == 0
                ? backpressuredSubmission(blocked)
                : okSubmission(admittedReads);
        });

        assertTrue(coordinator.submitRound());
        assertTrue(coordinator.submitRound());
        assertEquals(1, submissions[0]);
        assertEquals(128, submissions[1],
            "an OK socket must continue while its peer waits for admission");
        assertEquals(0, admittedReads.get());

        blocked.complete(null);
        assertTrue(coordinator.submitRound());
        assertEquals(2, submissions[0]);
    }

    @Test
    void teardownKeepsReceivingWhileBackpressuredAdmissionIsOutstanding() {
        CompletableFuture<Void> stage = new CompletableFuture<>();
        var coordinator = coordinator(1,
            index -> backpressuredSubmission(stage));
        assertFalse(coordinator.submitRound());

        int[] turns = {0};
        long drained = coordinator.awaitPendingWhileReceiving(
            System.nanoTime() + TimeUnit.SECONDS.toNanos(5), "test teardown drain", 0L, waitMillis -> {
                if (++turns[0] == 3) {
                    stage.complete(null);
                    return 1;
                }
                return 0;
            });

        assertEquals(3, turns[0]);
        assertEquals(1L, drained);
        assertEquals(0, coordinator.pendingCount());
    }

    @Test
    void teardownKeepsReceivingUntilOwedEchoArrivesAfterOk() {
        var coordinator = coordinator(1,
            index -> okSubmission(new AtomicInteger()));
        assertTrue(coordinator.submitRound());
        assertEquals(64L, coordinator.admittedCount());

        int[] turns = {0};
        long drained = coordinator.awaitPendingWhileReceiving(
            System.nanoTime() + TimeUnit.SECONDS.toNanos(5), "test teardown drain", 0L,
            waitMillis -> ++turns[0] < 3 ? 0 : 64);

        assertEquals(3, turns[0]);
        assertEquals(64L, drained);
        assertThrows(IllegalStateException.class, () -> coordinator.awaitPendingWhileReceiving(
            System.nanoTime() + TimeUnit.SECONDS.toNanos(1), "extra echo", 65, wait -> 0));
    }

    @Test
    void activeDrainReportsTimeoutForOutstandingEchoWithoutPendingAdmission() {
        var coordinator = coordinator(1, index -> okSubmission(new AtomicInteger()));
        assertTrue(coordinator.submitRound());
        assertEquals(0, coordinator.pendingCount());

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> coordinator.awaitPendingWhileReceiving(
                System.nanoTime(), "test active drain", 0L,
                waitMillis -> { throw new AssertionError("drain deadline already expired"); }));

        assertEquals("test active drain timed out", failure.getMessage());
    }

    @Test
    void teardownReportsTimeoutForOutstandingBackpressure() {
        var coordinator = coordinator(1,
            index -> backpressuredSubmission(new CompletableFuture<>()));
        assertFalse(coordinator.submitRound());

        int[] turns = {0};
        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> coordinator.awaitPendingWhileReceiving(
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200), "test teardown drain", 0L,
                waitMillis -> {
                    turns[0]++;
                    return 0;
                }));

        assertTrue(failure.getMessage().endsWith(" timed out"));
        assertTrue(turns[0] > 0);
    }

    @Test
    void admissionOnlyRunPollsAndResubmitsOnCallerThread() {
        Thread callerThread = Thread.currentThread();
        List<Thread> submitThreads = new ArrayList<>();
        CompletableFuture<Void> first = new CompletableFuture<>();
        long activeEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        IllegalArgumentException terminalFailure =
            new IllegalArgumentException("stop test admission loop");

        int[] submissions = {0};
        int[] pollTurns = {0};
        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> PerfMultiRoutedSendCoordinator.runAdmissions(1, activeEnd,
                timeoutMillis -> {
                    pollTurns[0]++;
                    first.complete(null);
                },
                index -> {
                    submitThreads.add(Thread.currentThread());
                    submissions[0]++;
                    if (submissions[0] == 1) {
                        return backpressuredSubmission(first);
                    }
                    throw terminalFailure;
                }, Duration.ofSeconds(1), "test admission-only sends"));

        assertSame(terminalFailure, failure.getCause());
        assertEquals(1, pollTurns[0],
            "the harness-owned completion poller drives the admission");
        assertEquals(2, submissions[0]);
        assertEquals(List.of(callerThread, callerThread), submitThreads);
    }

    private static PerfSocketPollSet readyPollSet(PairSocket receiver, PairSocket peer) {
        String endpoint = "inproc://perf-java-routed-coordinator-" + System.nanoTime();
        receiver.bind(endpoint);
        peer.connect(endpoint);
        peer.send().message(Message.from("poll wakeup")).submit_sync();
        return PerfSocketPollSet.fromSockets(List.of(receiver), PollEventFlags.POLLIN);
    }

    private static PerfMultiPacing.Schedule dueSchedule() {
        return new PerfMultiPacing.Schedule(System.nanoTime() - TimeUnit.SECONDS.toNanos(1),
            1_000_000_000);
    }

    private static PerfMultiRoutedSendCoordinator.BackpressureCoordinator
            coordinator(int socketCount,
                        PerfMultiRoutedSendCoordinator.Submitter submitter) {
        return new PerfMultiRoutedSendCoordinator.BackpressureCoordinator(
            socketCount, Long.MAX_VALUE, submitter);
    }

    private static SendSubmission okSubmission(AtomicInteger admittedReads) {
        return new SendSubmission() {
            @Override
            public SubmitResult result() {
                return SubmitResult.OK;
            }

            @Override
            public CompletionStage<Void> admitted() {
                admittedReads.incrementAndGet();
                throw new AssertionError("OK admission stage was inspected");
            }
        };
    }

    private static SendSubmission backpressuredSubmission(
            CompletionStage<Void> admitted) {
        return new SendSubmission() {
            @Override
            public SubmitResult result() {
                return SubmitResult.BACKPRESSURED;
            }

            @Override
            public CompletionStage<Void> admitted() {
                return admitted;
            }
        };
    }
}
