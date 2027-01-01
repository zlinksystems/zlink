/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.internal.ContractAccess;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** The receive owner of a Server socket submits the waiting replies wherever it waits itself. */
final class ZLinkClientServerReplyRetryOwnerTest {
    private static final Duration IDLE = Duration.ofMillis(250);
    private static final int REPLY_BYTES = 1024;
    private static final long REPLY_MEMORY = 4096L + REPLY_BYTES * 2L;

    @Test
    void aPollThatHasNoWaitingReplyKeepsItsIdleTimeoutAndIsNotWoken() throws Exception {
        try (var server = new Server(1024L * 1024L)) {
            server.start();
            assertEquals(IDLE, server.router.nextPoll());

            server.receive("direct");
            server.handled.take().sendReply();

            assertEquals("direct", server.router.sent.poll(5, TimeUnit.SECONDS));
            assertEquals(IDLE, server.router.nextPoll());
            assertEquals(0, server.router.wakes.get());
            assertTrue(server.router.pollTimeouts.stream().allMatch(IDLE::equals));
        }
    }

    @Test
    void aReplyThatBeginsToWaitEndsThePollThatIsAlreadyRunning() throws Exception {
        try (var server = new Server(1024L * 1024L)) {
            server.start();
            server.receive("waits");
            var request = server.handled.take();
            // This poll never returns by itself.
            server.router.awaitPolling();
            server.router.blocked = true;

            request.sendReply();

            server.router.awaitPollTimeout(ZLinkClientServerReplyQueue.RETRY_INTERVAL);
            server.router.blocked = false;
            server.router.elapse();
            assertEquals("waits", server.router.sent.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void repliesGoOutWhileTheOwnerWaitsForJobMemoryThatTheyFill() throws Exception {
        try (var server = new Server(REPLY_MEMORY)) {
            server.start();
            server.receive("fills");
            var request = server.handled.take();
            server.router.awaitPolling();
            server.router.blocked = true;
            request.sendReply();
            assertTrue(server.jobs.jobMemoryBytes() >= server.jobs.jobMemoryLimitBytes());
            server.receive("next");
            server.awaitPermitWait();
            assertEquals(1, server.router.received.get());

            // Only this reply can bring the job memory down.
            server.router.awaitReplyTurn();
            server.router.blocked = false;
            server.router.elapse();

            assertEquals("fills", server.router.sent.poll(5, TimeUnit.SECONDS));
            assertEquals("next", server.handled.poll(5, TimeUnit.SECONDS).name);
            assertTrue(server.router.readableEnabled);
        }
    }

    @Test
    void aReplyThatBeginsToWaitAfterThePermitWaitStartedStillGoesOut() throws Exception {
        try (var server = new Server(REPLY_MEMORY)) {
            server.start();
            server.receive("late");
            var request = server.handled.take();
            server.router.awaitPolling();
            var held =
                    server.jobs
                            .acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            held.queued(REPLY_BYTES);
            server.receive("next");
            server.awaitPermitWait();
            server.awaitNoReceiveTurn();
            server.router.blocked = true;

            // The handler ends after the limit was reached and the owner left its thread.
            request.sendReply();
            server.router.awaitReplyTurn();
            held.close();
            server.router.blocked = false;
            server.router.elapse();

            assertEquals("late", server.router.sent.poll(5, TimeUnit.SECONDS));
            assertEquals("next", server.handled.poll(5, TimeUnit.SECONDS).name);
        }
    }

    @Test
    void repliesGoOutWhileTheOwnerBacksOffAfterAReceiveFailure() throws Exception {
        try (var server = new Server(1024L * 1024L)) {
            server.start();
            server.receive("waits");
            var request = server.handled.take();
            server.router.awaitPolling();
            server.router.blocked = true;
            request.sendReply();
            server.router.awaitPollTimeout(ZLinkClientServerReplyQueue.RETRY_INTERVAL);

            // Every poll fails from here, so only the backoff can submit the reply.
            server.router.failPolls = true;
            server.router.elapse();
            assertTrue(server.failures.await(5, TimeUnit.SECONDS));
            server.router.blocked = false;

            assertEquals("waits", server.router.sent.poll(5, TimeUnit.SECONDS));
            server.router.failPolls = false;
        }
    }

    @Test
    void theOwnerSubmitsWaitingRepliesSeveralTimesInOneLongBackoff() throws Exception {
        try (var server = new Server(1024L * 1024L)) {
            server.start();
            server.receive("waits");
            var request = server.handled.take();
            server.router.awaitPolling();
            server.router.blocked = true;
            request.sendReply();
            server.router.awaitPollTimeout(ZLinkClientServerReplyQueue.RETRY_INTERVAL);

            server.router.failPolls = true;
            server.router.elapse();
            // The backoff reaches its longest time after the fourth failure in a row.
            await(() -> server.router.refusedAtFailure.size() >= 6, "the polls did not fail");
            var refused = List.copyOf(server.router.refusedAtFailure);

            assertTrue(refused.get(5) - refused.get(4) >= 3, refused.toString());
            server.router.failPolls = false;
        }
    }

    @Test
    void closeEndsTheOwnerThatServesRepliesWithoutAPermit() throws Exception {
        try (var server = new Server(REPLY_MEMORY)) {
            server.start();
            server.receive("fills");
            var request = server.handled.take();
            server.router.awaitPolling();
            server.router.blocked = true;
            request.sendReply();
            server.receive("next");
            server.awaitPermitWait();
            server.router.awaitReplyTurn();

            server.loops.close();
            server.router.elapse();
            server.loops.awaitTermination();
            server.replies.abandon();

            assertEquals("fills:shutdown", server.dropped.poll(5, TimeUnit.SECONDS));
            assertEquals(0L, server.jobs.jobMemoryBytes());
            assertEquals(0L, server.jobs.snapshot().capacityWaiters());
        }
    }

    @Test
    void newRequestsAreReceivedWhileRepliesKeepEntering() throws Exception {
        int maxAdded = 200;
        try (var server = new Server(1024L * 1024L)) {
            server.start();
            server.receive("seed");
            var seed = server.handled.take();
            server.router.blocked = true;
            seed.sendReply();
            server.router.awaitPollTimeout(ZLinkClientServerReplyQueue.RETRY_INTERVAL);

            var added = new AtomicInteger();
            var incomingHandled = new java.util.concurrent.atomic.AtomicBoolean();
            server.router.onReply =
                    () -> {
                        if (!incomingHandled.get() && added.get() < maxAdded) {
                            String label = "added-" + added.incrementAndGet();
                            seed.sendAnother(label, server.router.registerToken(label));
                        }
                    };
            server.router.blocked = false;
            server.receive("incoming");

            Request next = server.handled.poll(5, TimeUnit.SECONDS);
            incomingHandled.set(true);
            assertEquals("incoming", next.name);
            int addedAtIncoming = added.get();
            assertTrue(
                    addedAtIncoming < maxAdded,
                    "new request waited for all " + addedAtIncoming + " added replies");
            server.router.onReply = () -> {};
            next.received.close();
            while (server.replies.hasWaiting()) {
                server.router.elapse();
                Thread.yield();
            }
            assertEquals(0L, server.jobs.jobMemoryBytes());
        }
    }

    private static final class Request {
        final String name;
        private final Received received;
        private final ZLinkClientServerReplyQueue.Origin origin;

        private Request(String name, Received received, ZLinkClientServerReplyQueue.Origin origin) {
            this.name = name;
            this.received = received;
            this.origin = origin;
        }

        /** What a handler's turn does with its reply. */
        void sendReply() {
            Message reply = Message.from(new byte[REPLY_BYTES]);
            try (received) {
                origin.connection().submit(origin.arrival(), received, reply, header(name), null);
            }
        }

        /** Submits another reply on the same connection while replies keep arriving. */
        void sendAnother(String label, long token) {
            Received extra = new Received();
            ContractAccess.receivedPopulateRoutedSinglePart(
                    extra,
                    RoutingId.from("client").toBytes(),
                    Message.from(label),
                    token,
                    true,
                    (parts, flags) -> {},
                    null);
            ContractAccess.receivedSetReplyTokenOwner(extra, this);
            Message reply = Message.from(new byte[REPLY_BYTES]);
            try (extra) {
                origin.connection().submit(origin.arrival(), extra, reply, header(label), null);
            }
        }
    }

    private static ZLinkChannelEnvelope.Header header(String name) {
        return ZLinkChannelEnvelope.create(
                ZLinkChannelEnvelope.KIND_REQUEST,
                "orders",
                name,
                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                null,
                Map.of(),
                null);
    }

    private static final class Server implements AutoCloseable {
        final PollingRouter router = new PollingRouter();
        final BlockingQueue<Request> handled = new LinkedBlockingQueue<>();
        final BlockingQueue<String> dropped = new LinkedBlockingQueue<>();
        final CountDownLatch failures = new CountDownLatch(1);
        final ZLinkApplicationJobQueue jobs;
        final ZLinkClientServerReplyQueue replies;
        final ZLinkChannelReceiveLoops loops;

        Server(long memoryLimit) {
            jobs =
                    ZLinkApplicationJobQueueTesting.withMemoryLimit(
                            ZLinkApplicationJobQueueProfile.BALANCED,
                            OptionalLong.empty(),
                            new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                            80,
                            60,
                            memoryLimit);
            replies =
                    new ZLinkClientServerReplyQueue(
                            "orders",
                            router,
                            jobs,
                            new ZLinkClientServerReplyQueue.Outcomes() {
                                @Override
                                public void sent(ZLinkClientServerReplyQueue.WaitingReply reply) {}

                                @Override
                                public void failed(
                                        ZLinkClientServerReplyQueue.WaitingReply reply,
                                        ZLinkDispatchErrorReason reason,
                                        ZLinkDispatchErrorAction action,
                                        Throwable cause) {
                                    dropped.add(
                                            reply.request.messageName() + ":" + reason.traceName());
                                }
                            },
                            router::now,
                            System::currentTimeMillis);
            loops = new ZLinkChannelReceiveLoops(jobs);
        }

        void start() {
            loops.startRequest(
                    router,
                    replies,
                    null,
                    (received, permit) -> {
                        permit.queued();
                        permit.handlerStarted();
                        String name = received.parts().getFirst().toUtf8String();
                        handled.add(new Request(name, received, replies.origin(received)));
                        return true;
                    },
                    failure -> failures.countDown());
        }

        void receive(String name) {
            router.inbound.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("client")),
                            Optional.empty(),
                            Optional.of(1L),
                            List.of(Message.from(name))));
            router.elapse();
        }

        void awaitPermitWait() {
            await(() -> jobs.snapshot().capacityWaiters() == 1, "the owner took a permit");
        }

        /** The receive turn returned its thread, which now waits for another task. */
        void awaitNoReceiveTurn() {
            await(
                    () ->
                            !router.polling
                                    && (router.owner.getState() == Thread.State.WAITING
                                            || router.owner.getState()
                                                    == Thread.State.TIMED_WAITING),
                    "the receive turn kept its thread");
        }

        @Override
        public void close() {
            loops.close();
            router.close();
            loops.awaitTermination();
            replies.abandon();
            handled.forEach(request -> request.received.close());
            jobs.close();
        }
    }

    private static void await(java.util.function.BooleanSupplier condition, String message) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() - end < 0L, message);
            Thread.onSpinWait();
        }
    }

    /** A poll ends only for a readable record, a wake, or {@link #elapse}: never by time. */
    private static final class PollingRouter
            extends ZLinkChannelReceiveLoopsApplicationJobQueueTest.FakeRouter {
        final BlockingQueue<String> sent = new LinkedBlockingQueue<>();
        final BlockingQueue<Duration> polls = new LinkedBlockingQueue<>();
        final List<Duration> pollTimeouts = new java.util.concurrent.CopyOnWriteArrayList<>();
        final AtomicInteger wakes = new AtomicInteger();
        // The clock of the retry interval. It moves only when a poll ends by its timeout.
        final AtomicLong nanos = new AtomicLong();
        final AtomicInteger received = new AtomicInteger();
        final AtomicInteger refused = new AtomicInteger();
        // How many submits were refused before each failed poll.
        final List<Integer> refusedAtFailure = new java.util.concurrent.CopyOnWriteArrayList<>();
        volatile boolean blocked;
        volatile boolean failPolls;
        volatile boolean readableEnabled = true;
        volatile boolean polling;
        volatile Thread owner;
        volatile Runnable onReply = () -> {};
        private boolean ended;
        private boolean closed;

        @Override
        public boolean waitForReadable(Duration timeout) {
            owner = Thread.currentThread();
            pollTimeouts.add(timeout);
            polls.add(timeout);
            if (failPolls) {
                refusedAtFailure.add(refused.get());
                throw new IllegalStateException("poll failed");
            }
            synchronized (this) {
                polling = true;
                try {
                    while (!ended && !closed && !readable()) {
                        // Zero asks for no wait.
                        if (timeout.isZero()) break;
                        wait();
                    }
                    ended = false;
                    return readable();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                } finally {
                    polling = false;
                }
            }
        }

        private boolean readable() {
            return readableEnabled && !inbound.isEmpty();
        }

        /** A look at the clock takes one interval while the owner does not poll. */
        long now() {
            return failPolls
                    ? nanos.addAndGet(ZLinkClientServerReplyQueue.RETRY_INTERVAL.toNanos())
                    : nanos.get();
        }

        /** Ends the current poll as its timeout would. */
        synchronized void elapse() {
            nanos.addAndGet(ZLinkClientServerReplyQueue.RETRY_INTERVAL.toNanos());
            ended = true;
            notifyAll();
        }

        @Override
        public synchronized void wakeReceiveOwner() {
            wakes.incrementAndGet();
            ended = true;
            notifyAll();
        }

        @Override
        public synchronized void setReadableEnabled(boolean enabled) {
            readableEnabled = enabled;
            notifyAll();
        }

        Duration nextPoll() throws InterruptedException {
            return polls.poll(5, TimeUnit.SECONDS);
        }

        void awaitPolling() {
            await(() -> polling && inbound.isEmpty(), "the owner does not poll");
        }

        void awaitPollTimeout(Duration expected) {
            await(() -> polling && expected.equals(pollTimeouts.getLast()), "no retry interval");
        }

        /** The owner polls for the next retry only. An earlier poll of no time may still end. */
        void awaitReplyTurn() {
            await(
                    () ->
                            polling
                                    && !readableEnabled
                                    && ZLinkClientServerReplyQueue.RETRY_INTERVAL.equals(
                                            pollTimeouts.getLast()),
                    "no poll without receive");
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            ZLinkBackendReceived next = inbound.poll();
            if (next == null) return false;
            received.incrementAndGet();
            String name = next.parts().getFirst().toUtf8String();
            ContractAccess.receivedPopulateRoutedSinglePart(
                    target,
                    next.routingId().orElseThrow().toBytes(),
                    next.parts().getFirst(),
                    received.get(),
                    true,
                    (parts, flags) -> submit(name, parts.getFirst()),
                    null);
            ContractAccess.receivedSetReplyTokenOwner(target, this);
            names.put((long) received.get(), name);
            return true;
        }

        private final Map<Long, String> names = new java.util.concurrent.ConcurrentHashMap<>();
        private final AtomicLong nextExtraToken = new AtomicLong(10_000L);

        long registerToken(String label) {
            long token = nextExtraToken.incrementAndGet();
            names.put(token, label);
            return token;
        }

        @Override
        public void reply(RoutingId routingId, ReplyToken token, Message reply) {
            onReply.run();
            submit(names.get(ContractAccess.replyTokenValue(token)), reply);
        }

        private void submit(String name, Message reply) {
            if (blocked) {
                refused.incrementAndGet();
                throw new ZlinkSubmitException(SubmitResult.BACKPRESSURED);
            }
            reply.close();
            sent.add(name);
        }

        @Override
        public synchronized void close() {
            closed = true;
            notifyAll();
        }
    }
}
