/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;

class CompletionStrandContractTest {
    private static final Duration TIMEOUT =
        Duration.ofMillis(TestSupport.DEFAULT_TIMEOUT_MS);
    // The busy continuation is six times the drain budget, leaving a clear
    // margin between normal scheduling noise and a serialized poller.
    private static final Duration OTHER_DRAIN_BUDGET = Duration.ofMillis(50);
    private static final Duration BUSY_TIME = OTHER_DRAIN_BUDGET.multipliedBy(6);

    @Test
    void completionProgressesWhileCommonPoolIsOccupied() throws Exception {
        runIsolated("pool");
    }

    @Test
    void blockedContinuationAllowsAnotherSocketToNotify() throws Exception {
        runIsolated("socket");
    }

    @Test
    void idleCompletionWorkersRetireAfterConcurrentCallbacks() throws Exception {
        runIsolated("idle");
    }

    @Test
    void completionWorkerAllowsJvmExit() throws Exception {
        runIsolated("exit");
    }

    // Isolate the common pool size, worker lifetime and process exit from Gradle.
    private static void runIsolated(String scenario) throws Exception {
        var child = new ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "--enable-native-access=ALL-UNNAMED", "-Djava.util.concurrent.ForkJoinPool.common.parallelism=1",
            "-cp", System.getProperty("java.class.path"),
            CompletionStrandContractTest.class.getName(), scenario)
            .inheritIO().start();
        try {
            assertTrue(child.waitFor(60, TimeUnit.SECONDS), scenario);
            assertEquals(0, child.exitValue(), scenario);
        } finally {
            child.destroyForcibly();
        }
    }

    public static void main(String[] args) throws Exception {
        try (Fixture fixture = new Fixture()) {
            warmUp(fixture);
            switch (args[0]) {
                case "pool" -> {
                    var entered = new CountDownLatch(1);
                    var release = new CountDownLatch(1);
                    var blocker = CompletableFuture.supplyAsync(() -> {
                        hold(entered, release);
                        return true;
                    });
                    try {
                        assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
                        warmUp(fixture);
                    } finally {
                        release.countDown();
                        await(blocker);
                    }
                }
                case "socket" -> {
                    var entered = new CountDownLatch(1);
                    var release = new CountDownLatch(1);
                    var first = request(fixture.a, "A").thenAccept(parts -> {
                        Message.closeAll(parts);
                        hold(entered, release);
                    });
                    try {
                        fixture.echo("A");
                        fixture.waitFor(1);
                        assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
                        var other = request(fixture.b, "B").thenAccept(Message::closeAll);
                        fixture.echo("B");
                        fixture.waitFor(2);
                        await(other);
                    } finally {
                        release.countDown();
                        await(first);
                    }
                }
                case "idle" -> verifyWorkerRetirement(fixture);
                case "exit" -> {
                    var worker = request(fixture.a, "exit").thenApply(parts -> {
                        Message.closeAll(parts);
                        return Thread.currentThread();
                    });
                    fixture.echo("exit");
                    fixture.waitFor(1);
                    assertTrue(await(worker).isDaemon());
                }
                default -> throw new AssertionError(args[0]);
            }
        }
    }

    private static void hold(CountDownLatch entered, CountDownLatch release) {
        entered.countDown();
        try {
            release.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static void verifyWorkerRetirement(Fixture fixture) throws Exception {
        int count = 256;
        var entered = new CountDownLatch(count);
        var release = new CountDownLatch(1);
        var workers = ConcurrentHashMap.<Thread>newKeySet();
        var sockets = new ArrayList<DealerSocket>();
        var callbacks = new ArrayList<CompletableFuture<Void>>();
        try {
            for (int i = 0; i < count; i++) {
                var socket = fixture.context.createDealerSocket();
                sockets.add(socket);
                socket.connect(fixture.endpoint);
                fixture.poller.add(socket, i + 3, PollEventFlags.POLLCOMPLETION);
                callbacks.add(request(socket, "hold").thenAccept(parts -> {
                    Message.closeAll(parts);
                    workers.add(Thread.currentThread());
                    hold(entered, release);
                }));
                fixture.echo("hold");
                fixture.waitFor(i + 3);
            }
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertEquals(count, workers.size());
        } finally {
            release.countDown();
            for (var socket : sockets)
                socket.close();
        }
        for (var callback : callbacks)
            await(callback);
        // The warm-up thread can still be returning to the pool at first submission.
        TestSupport.awaitCondition(() -> Thread.getAllStackTraces().keySet().stream()
            .filter(thread -> thread.getName().startsWith("zlink-completion-"))
            .count() == 1, 30000);
    }

    @Test
    void heavyContinuationDoesNotDelayOtherSocketDrain() throws Exception {
        try (Fixture fixture = new Fixture()) {
            warmUp(fixture);
            var heavy = request(fixture.a, "A").thenAccept(parts -> {
                Message.closeAll(parts);
                burnCpu();
            });
            fixture.echo("A");
            var other = request(fixture.b, "B").thenAccept(Message::closeAll);
            long start = System.nanoTime();
            fixture.waitFor(1);
            fixture.echo("B");
            fixture.waitFor(2);
            Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
            await(heavy);
            await(other);
            assertTrue(elapsed.compareTo(OTHER_DRAIN_BUDGET) < 0,
                () -> "B drain took " + elapsed.toMillis() + " ms");
        }
    }

    @Test
    @Timeout(10)
    void lateDrainOnClosedSocketDoesNotDelayOtherSocket() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var first = request(fixture.a, "first").thenAccept(parts -> {
                Message.closeAll(parts);
                entered.complete(null);
                release.join();
            });
            var late = request(fixture.a, "late").thenAccept(Message::closeAll);
            fixture.echo("first");
            fixture.waitFor(1);
            await(entered);

            var barrier = new CompletionBarrier();
            var measured = new FutureTask<>(() -> {
                fixture.waitFor(1);
                var events = new PollEvents(2);
                long deadline = System.nanoTime() + TIMEOUT.toNanos();
                do {
                    fixture.poller.wait(events,
                        Duration.ofNanos(Math.max(0, deadline - System.nanoTime())));
                    for (int i = 0; i < events.readyCount(); i++) {
                        if (events.slot(i) == 2
                                && events.hasEvent(i, PollEventFlags.POLLCOMPLETION))
                            return System.nanoTime();
                    }
                } while (System.nanoTime() < deadline);
                throw new AssertionError("B did not report POLLCOMPLETION");
            });
            long start;
            try {
                fixture.echo("late");
                var other = request(fixture.b, "other").thenAccept(Message::closeAll);
                Thread poller;
                owner(fixture.a).observer = new CompletionOwner.Observer() {
                    @Override
                    public void beforeHandoff() {
                        barrier.run();
                    }
                };
                poller = Thread.ofPlatform().daemon().start(measured);
                try {
                    barrier.awaitEntry();
                    fixture.echo("other");
                    fixture.a.close();
                    start = System.nanoTime();
                } finally {
                    barrier.release();
                }
                long finished;
                try {
                    finished = measured.get(OTHER_DRAIN_BUDGET.toNanos(), TimeUnit.NANOSECONDS);
                } catch (java.util.concurrent.TimeoutException failure) {
                    throw new AssertionError("B drain exceeded " + OTHER_DRAIN_BUDGET.toMillis()
                        + " ms while the closed socket had an active runner: "
                        + java.util.Arrays.toString(poller.getStackTrace()), failure);
                }
                assertTrue(finished - start < OTHER_DRAIN_BUDGET.toNanos(),
                    "B drain exceeded its budget during closed socket handoff");
                assertFalse(late.isDone(), "late settlement must follow the active continuation");
                await(other);
            } finally {
                release.complete(null);
            }
            await(first);
            await(late);
        }
    }

    @Test
    @Timeout(10)
    void singleThreadPollPublishesEveryDrainedReplyWhileContinuationIsBusy() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var busy = request(fixture.a, "warmup").thenAccept(parts -> {
                Message.closeAll(parts);
                entered.complete(null);
                release.join();
            });
            fixture.echo("warmup");
            fixture.waitFor(1);
            var replies = new ArrayList<CompletableFuture<List<Message>>>();
            try {
                await(entered);
                var drained = new AtomicInteger();
                owner(fixture.a).observer = new CompletionOwner.Observer() {
                    @Override
                    public void recordClosed() {
                        drained.incrementAndGet();
                    }
                };
                for (int i = 0; i < 8; i++)
                    replies.add(request(fixture.a, Integer.toString(i)));
                for (int i = 0; i < replies.size(); i++)
                    fixture.echo(Integer.toString(i));
                int checked = 0;
                while (checked < replies.size()) {
                    fixture.waitFor(1);
                    assertTrue(drained.get() > checked);
                    while (checked < drained.get()) {
                        var reply = replies.get(checked);
                        assertTrue(reply.isDone(), "poll returned before reply " + checked);
                        assertEquals(Integer.toString(checked),
                            reply.getNow(null).getFirst().toUtf8String());
                        checked++;
                    }
                }
            } finally {
                release.complete(null);
                for (var reply : replies) {
                    if (reply.isDone())
                        Message.closeAll(reply.join());
                    else
                        reply.thenAccept(Message::closeAll);
                }
            }
            await(busy);
        }
    }

    @Test
    void aggregateAndDirectExecutorRunOffPollerThread() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var reply = request(fixture.a, "aggregate");
            var all = CompletableFuture.allOf(reply).thenApply(v -> Thread.currentThread());
            var any = CompletableFuture.anyOf(reply).thenApply(v -> Thread.currentThread());
            var direct = reply.thenApplyAsync(v -> Thread.currentThread(), Runnable::run);
            fixture.echo("aggregate");
            fixture.waitFor(1);
            assertTrue(reply.isDone());
            try {
                for (var callback : List.of(all, any, direct))
                    assertNotSame(Thread.currentThread(), await(callback));
            } finally {
                Message.closeAll(reply.getNow(null));
            }
        }
    }

    @Test
    void continuationRunsOffPollerThread() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var thread = request(fixture.a, "A").thenApply(parts -> {
                Message.closeAll(parts);
                return Thread.currentThread();
            });
            fixture.echo("A");
            fixture.waitFor(1);
            assertNotSame(Thread.currentThread(), await(thread));
        }
    }

    @Test
    void sameSocketCompletionOrderPreserved() throws Exception {
        try (Fixture fixture = new Fixture()) {
            List<String> expected = List.of("0", "1", "2", "3", "4", "5");
            List<String> observed = new CopyOnWriteArrayList<>();
            List<CompletableFuture<Void>> callbacks = new ArrayList<>();
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            for (String id : expected) {
                callbacks.add(request(fixture.a, id).thenAccept(parts -> {
                    observed.add(parts.getFirst().toUtf8String());
                    Message.closeAll(parts);
                    if (id.equals(expected.getFirst())) {
                        entered.complete(null);
                        release.join();
                    }
                }));
            }
            fixture.echo(expected.getFirst());
            var poll = new FutureTask<>(() -> fixture.waitFor(1));
            Thread.ofPlatform().daemon().start(poll);
            try {
                await(entered);
                poll.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                for (String id : expected.subList(1, expected.size())) {
                    fixture.echo(id);
                    fixture.waitFor(1);
                }
                assertEquals(List.of(expected.getFirst()), observed);
                assertFalse(callbacks.subList(1, callbacks.size()).stream()
                    .anyMatch(CompletableFuture::isDone));
            } finally {
                release.complete(null);
            }
            for (var callback : callbacks)
                await(callback);
            assertEquals(expected, observed);
        }
    }

    @Test
    void blockingTerminalStaysInline() throws Exception {
        try (Fixture fixture = new Fixture()) {
            List<String> observed = new CopyOnWriteArrayList<>();
            var release = new CompletableFuture<Void>();
            var entered = new CompletableFuture<Void>();
            var first = request(fixture.a, "first").thenAccept(parts -> {
                Message.closeAll(parts);
                observed.add("first");
                entered.complete(null);
                release.join();
            });
            var queued = request(fixture.a, "queued").thenAccept(parts -> {
                Message.closeAll(parts);
                observed.add("queued");
            });
            var inline = request(fixture.a, "inline").thenApply(parts -> {
                Message.closeAll(parts);
                observed.add("inline");
                return Thread.currentThread();
            });

            fixture.echo("first");
            var poll = new FutureTask<>(() -> fixture.waitFor(1));
            Thread.ofPlatform().daemon().start(poll);
            try {
                await(entered);
                poll.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                fixture.echo("queued");
                fixture.waitFor(1);
                assertTrue(fixture.poller.remove(fixture.a));

                AtomicReference<Thread> caller = new AtomicReference<>();
                var sync = new FutureTask<>(() -> {
                    caller.set(Thread.currentThread());
                    var parts = fixture.a.request().message(Message.from("sync"))
                        .timeout(TIMEOUT).submit_sync();
                    observed.add(parts.getFirst().toUtf8String());
                    Message.closeAll(parts);
                    return null;
                });
                Thread.ofPlatform().daemon().start(sync);
                fixture.echo("inline");
                fixture.echo("sync");
                release.complete(null);
                sync.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertSame(caller.get(), await(inline));
                assertEquals(List.of("first", "queued", "inline", "sync"), observed);
                await(queued);
            } finally {
                release.complete(null);
            }
            await(first);
        }
    }

    @Test
    void continuationsCanSubmitSyncToEachOthersSockets() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var entered = new java.util.concurrent.CountDownLatch(2);
            var start = new CompletableFuture<Void>();
            var a = request(fixture.a, "A").thenApply(parts ->
                crossSocketReply(parts, fixture.b, "from A", entered, start));
            fixture.echo("A");
            fixture.waitFor(1);
            var b = request(fixture.b, "B").thenApply(parts ->
                crossSocketReply(parts, fixture.a, "from B", entered, start));
            fixture.echo("B");
            fixture.waitFor(2);
            try {
                assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
                assertTrue(fixture.poller.remove(fixture.a));
                assertTrue(fixture.poller.remove(fixture.b));
            } finally {
                start.complete(null);
            }
            var first = fixture.echoNext();
            var second = fixture.echoNext();
            assertEquals(java.util.Set.of("from A", "from B"), java.util.Set.of(first, second));
            assertEquals("from A", await(a));
            assertEquals("from B", await(b));
        }
    }

    private static String crossSocketReply(List<Message> parts, DealerSocket destination,
                                          String id, java.util.concurrent.CountDownLatch entered,
                                          CompletableFuture<Void> start) {
        Message.closeAll(parts);
        entered.countDown();
        start.join();
        var reply = destination.request().message(Message.from(id)).timeout(TIMEOUT).submit_sync();
        try {
            return reply.getFirst().toUtf8String();
        } finally {
            Message.closeAll(reply);
        }
    }

    @Test
    void closeCompletesQueuedSettlementsOnce() throws Exception {
        for (boolean closeFromContinuation : List.of(false, true)) {
            try (Fixture fixture = new Fixture()) {
                var entered = new CompletableFuture<Void>();
                var release = new CompletableFuture<Void>();
                var count = new AtomicInteger();
                var closeReturned = new CompletableFuture<Long>();
                List<AtomicInteger> calls = new ArrayList<>();
                List<CompletableFuture<Void>> queued = new ArrayList<>();
                var first = request(fixture.a, "first").thenAccept(parts -> {
                    Message.closeAll(parts);
                    count.incrementAndGet();
                    entered.complete(null);
                    release.join();
                    if (closeFromContinuation) {
                        fixture.a.close();
                        closeReturned.complete(System.nanoTime());
                        assertTrue(queued.stream().allMatch(CompletableFuture::isDone),
                            "reentrant close must settle the queued replies before returning; closeFromContinuation="
                                + closeFromContinuation);
                    }
                });
                fixture.echo("first");
                var poll = new FutureTask<>(() -> fixture.waitFor(1));
                Thread.ofPlatform().daemon().start(poll);
                CompletableFuture<Long> completedAt;
                try {
                    await(entered);
                    poll.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    for (String id : List.of("one", "two", "three")) {
                        queued.add(request(fixture.a, id).thenAccept(parts -> {
                            Message.closeAll(parts);
                            count.incrementAndGet();
                        }));
                        fixture.echo(id);
                        fixture.waitFor(1);
                    }
                    assertFalse(queued.stream().anyMatch(CompletableFuture::isDone),
                        "later replies must queue behind the first continuation");
                    List<CompletableFuture<Void>> all = new ArrayList<>(queued);
                    all.add(first);
                    completedAt = CompletableFuture.allOf(all.toArray(CompletableFuture[]::new))
                        .thenApply(ignored -> System.nanoTime());
                    wrapQueuedSettlements(fixture.a, settlement -> {
                        var invocations = new AtomicInteger();
                        calls.add(invocations);
                        return () -> {
                            invocations.incrementAndGet();
                            settlement.run();
                        };
                    });
                    if (!closeFromContinuation) {
                        var close = new FutureTask<>(() -> {
                            fixture.a.close();
                            closeReturned.complete(System.nanoTime());
                            return null;
                        });
                        Thread.ofPlatform().daemon().start(close);
                        close.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                        assertFalse(queued.stream().anyMatch(CompletableFuture::isDone),
                            "external close must leave the queue with its active runner; closeFromContinuation="
                                + closeFromContinuation);
                    }
                } finally {
                    release.complete(null);
                }
                long deadline = await(closeReturned) + TIMEOUT.toNanos();
                long finished = completedAt.get(Math.max(0, deadline - System.nanoTime()),
                    TimeUnit.NANOSECONDS);
                assertTrue(finished <= deadline, "settlements exceeded the budget after close");
                awaitIdle(strand(fixture.a));
                assertEquals(1 + queued.size(), count.get());
                assertEquals(queued.size(), calls.size());
                for (var invocations : calls)
                    assertEquals(1, invocations.get(), "settlement complete() invocation count");
            }
        }
    }

    @Test
    void eachSubmissionCompletesItsQueuedSettlementsOnce() throws Exception {
        try (Fixture fixture = new Fixture()) {
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var completed = new CopyOnWriteArrayList<String>();
            var first = request(fixture.a, "first").thenAccept(parts -> {
                Message.closeAll(parts);
                entered.complete(null);
                release.join();
                completed.add("first");
            });
            fixture.echo("first");
            fixture.waitFor(1);
            try {
                await(entered);
                var queued = request(fixture.a, "queued").thenAccept(parts -> {
                    Message.closeAll(parts);
                    completed.add("queued");
                });
                fixture.echo("queued");
                fixture.waitFor(1);
                assertFalse(queued.isDone());
                release.complete(null);
                await(first);
                await(queued);
            } finally {
                release.complete(null);
            }

            var next = request(fixture.a, "next").thenAccept(parts -> {
                Message.closeAll(parts);
                completed.add("next");
            });
            fixture.echo("next");
            fixture.waitFor(1);
            await(next);
            assertEquals(List.of("first", "queued", "next"), completed);
        }
    }

    @Test
    void settlementFailureDoesNotStrandRemainingReplies() throws Exception {
        checkSubmissionDuringFailureCleanup(true);
    }

    @Test
    void drainDuringTaskCleanupContinuesAfterFailure() throws Exception {
        checkSubmissionDuringFailureCleanup(false);
    }

    private static void checkSubmissionDuringFailureCleanup(boolean alreadyQueued)
            throws Exception {
        try (Fixture fixture = new Fixture()) {
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var handling = new CompletableFuture<Throwable>();
            var finishHandling = new CompletableFuture<Void>();
            var injected = new AssertionError("injected settlement failure");
            var failingCalls = new AtomicInteger();
            var nextCalls = new AtomicInteger();
            var first = request(fixture.a, "first").thenAccept(parts -> {
                Message.closeAll(parts);
                entered.complete(null);
                release.join();
            });
            fixture.echo("first");
            fixture.waitFor(1);
            var previous = Thread.getDefaultUncaughtExceptionHandler();
            Thread.setDefaultUncaughtExceptionHandler((thread, failure) -> {
                if (failure == injected) {
                    handling.complete(failure);
                    finishHandling.join();
                } else if (previous != null) {
                    previous.uncaughtException(thread, failure);
                } else {
                    failure.printStackTrace();
                }
            });
            try {
                await(entered);
                var failing = request(fixture.a, "failing").thenAccept(parts -> {
                    Message.closeAll(parts);
                    failingCalls.incrementAndGet();
                });
                fixture.echo("failing");
                fixture.waitFor(1);
                wrapQueuedSettlements(fixture.a, settlement -> () -> {
                    settlement.run();
                    throw injected;
                });
                var next = request(fixture.a, "next").thenAccept(parts -> {
                    Message.closeAll(parts);
                    nextCalls.incrementAndGet();
                });
                if (alreadyQueued) {
                    fixture.echo("next");
                    fixture.waitFor(1);
                }
                release.complete(null);
                await(failing);
                assertSame(injected, await(handling));
                if (!alreadyQueued) {
                    fixture.echo("next");
                    fixture.waitFor(1);
                }
                await(next);
                assertEquals(1, failingCalls.get());
                assertEquals(1, nextCalls.get());

                // The failure handler stays blocked while close runs.
                var close = new FutureTask<Void>(() -> {
                    fixture.a.close();
                    return null;
                });
                Thread.ofPlatform().daemon().start(close);
                close.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                finishHandling.complete(null);
            } finally {
                release.complete(null);
                finishHandling.complete(null);
                Thread.setDefaultUncaughtExceptionHandler(previous);
            }
            await(first);
        }
    }

    @Test
    void heavyContinuationsOnDifferentSocketsRunConcurrently() throws Exception {
        try (Fixture fixture = new Fixture()) {
            warmUp(fixture);
            var entered = new CountDownLatch(2);
            var release = new CountDownLatch(1);
            java.util.function.Consumer<List<Message>> block = parts -> {
                Message.closeAll(parts);
                hold(entered, release);
            };
            var first = request(fixture.a, "A").thenAccept(block);
            var second = request(fixture.b, "B").thenAccept(block);
            try {
                fixture.echo("A");
                fixture.waitFor(1);
                fixture.echo("B");
                fixture.waitFor(2);
                assertTrue(entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            await(first);
            await(second);
        }
    }

    private static void burnCpu() {
        long start = System.nanoTime();
        while (System.nanoTime() - start < BUSY_TIME.toNanos())
            Thread.onSpinWait();
    }

    private static void warmUp(Fixture fixture) throws Exception {
        var reply = request(fixture.a, "warm-up").thenAccept(Message::closeAll);
        fixture.echo("warm-up");
        fixture.waitFor(1);
        await(reply);
    }

    // The preceding callback holds the runner while the test instruments
    // the queued notifications. Production tasks need no test wrapper.
    private static void wrapQueuedSettlements(DealerSocket socket,
            java.util.function.UnaryOperator<Runnable> wrap) throws ReflectiveOperationException {
        var strand = strand(socket);
        var field = strand.getClass().getDeclaredField("queue");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        var queue = (java.util.Queue<Runnable>) field.get(strand);
        for (int i = queue.size(); i > 0; i--)
            queue.add(wrap.apply(queue.remove()));
    }

    private static Object strand(DealerSocket socket) throws ReflectiveOperationException {
        var field = CompletionOwner.class.getDeclaredField("strand");
        field.setAccessible(true);
        return field.get(owner(socket));
    }

    private static void awaitIdle(Object strand) throws ReflectiveOperationException {
        var runner = strand.getClass().getDeclaredField("runner");
        runner.setAccessible(true);
        var active = (AtomicReference<?>) runner.get(strand);
        TestSupport.awaitCondition(() -> active.get() == null);
    }

    private static CompletionOwner owner(DealerSocket socket) {
        return ((NativeDealerSocket) socket).runtime().completionOwner();
    }

    private static CompletableFuture<List<Message>> request(DealerSocket socket, String id) {
        return socket.request().message(Message.from(id)).timeout(TIMEOUT)
            .submit().reply().toCompletableFuture();
    }

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static final class Fixture implements AutoCloseable {
        final Context context = Zlink.createContext();
        final RouterSocket router = context.createRouterSocket();
        final DealerSocket a = context.createDealerSocket();
        final DealerSocket b = context.createDealerSocket();
        final Poller poller = Zlink.createPoller();

        final String endpoint = TestSupport.inprocEndpoint("completion-strand");

        Fixture() {
            router.bind(endpoint);
            a.connect(endpoint);
            b.connect(endpoint);
            poller.add(a, 1, PollEventFlags.POLLCOMPLETION);
            poller.add(b, 2, PollEventFlags.POLLCOMPLETION);
        }

        void echo(String expected) {
            echo(expected, true);
        }

        String echoNext() {
            return echo(null, false);
        }

        private String echo(String expected, boolean checkOrder) {
            try (Received received = new Received()) {
                TestSupport.awaitCondition(() -> router.recv(received, RecvFlags.DONT_WAIT));
                String actual = received.firstPart().toUtf8String();
                if (checkOrder)
                    assertEquals(expected, actual);
                received.reply().message(received.firstPart()).submit();
                return actual;
            }
        }

        int waitFor(int slot) {
            var events = new PollEvents(1);
            assertEquals(1, poller.wait(events, TIMEOUT));
            assertEquals(slot, events.slot(0));
            assertTrue(events.hasEvent(0, PollEventFlags.POLLCOMPLETION));
            return slot;
        }

        @Override
        public void close() {
            poller.close();
            b.close();
            a.close();
            router.close();
            context.close();
        }
    }
}
