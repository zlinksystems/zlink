/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkHandlerFilterContext;
import systems.zlink.framework.ZLinkHandlerFilterNext;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkSmallSendSpaceBackend;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** Replies that find no send space, over real sockets. */
@Timeout(60)
final class ZLinkClientServerReplyWaitTest {
    static final int REPLY_BYTES = 256 * 1024;
    // Far more replies than one connection takes while its Client does not read.
    static final int BURST = 48;
    static final String CHANNEL = "orders";

    public record Ping(String value) {}

    public record Pong(String value) {}

    public record BrokenPing(String value) {}

    public static final class BrokenPong {
        public String getValue() {
            throw new IllegalStateException("this reply cannot be encoded");
        }
    }

    private static final Pattern FLOW_ID = Pattern.compile("\\bflow=(\\S+)");

    private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
    private final List<String> dropped = new CopyOnWriteArrayList<>();
    private final List<String> replied = new CopyOnWriteArrayList<>();
    private Level previousLevel;
    private final Handler records =
            new Handler() {
                @Override
                public void publish(LogRecord record) {
                    String text = record.getMessage();
                    if (text.contains("event_id=zlink.dispatch_error")) {
                        dropped.add(text);
                    } else if (text.contains("event_id=zlink.message_flow")
                            && text.contains("phase=replied")
                            && text.contains("surface=channel")) {
                        replied.add(text);
                    }
                }

                @Override
                public void flush() {}

                @Override
                public void close() {}
            };

    @BeforeEach
    void recordDispatchErrors() {
        previousLevel = logger.getLevel();
        logger.setLevel(Level.ALL);
        logger.addHandler(records);
    }

    @AfterEach
    void stopRecording() {
        logger.removeHandler(records);
        logger.setLevel(previousLevel);
    }

    @Test
    void aClientThatDoesNotReadHoldsNeitherTheHandlerThreadNorOtherClients() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow");
                var other = new Client(server.endpoint(), "other")) {
            slow.requestBurst(null);
            await(() -> server.handled.get() == BURST, "a reply held the only handler thread");
            List<String> names = List.copyOf(server.handledNames);
            other.read();

            for (int index = 0; index < 8; index++) {
                other.request("other-" + index, null).get(10, TimeUnit.SECONDS);
            }
            // The burst cannot have gone out: its Client read nothing.
            assertTrue(server.jobs().jobMemoryBytes() > REPLY_BYTES);

            slow.read();
            slow.awaitReplies(BURST);
            assertEquals(names, slow.replies);
            assertEquals(List.of(), recorded());
            await(() -> server.jobs().jobMemoryBytes() == 0L, "job memory was not returned");
        }
    }

    @Test
    void everyRequestOfTwoLoadedHostsWithSmallJobMemoryCompletes() throws Exception {
        int firstPort = freePort();
        int secondPort = freePort();
        // Two waiting replies reach the limit. The requests alone do not.
        long limit = 3L * REPLY_BYTES;
        try (var first = new Server(limit, firstPort, secondPort, true);
                var second = new Server(limit, secondPort, firstPort, true);
                var slowOfFirst = new Client(first, "slow");
                var slowOfSecond = new Client(second, "slow")) {
            var pending = new ArrayList<CompletableFuture<Pong>>();
            for (int index = 0; index < BURST; index++) {
                pending.add(first.requestPeer("a-" + index));
                pending.add(second.requestPeer("b-" + index));
            }
            int unread = 16;
            for (int index = 0; index < unread; index++) {
                slowOfFirst.request("unread-" + index, null);
                slowOfSecond.request("unread-" + index, null);
            }
            await(
                    () ->
                            first.handled.get() == BURST + unread
                                    && second.handled.get() == BURST + unread,
                    "a request did not arrive");
            first.gate.complete(null);
            second.gate.complete(null);

            // The replies that nobody reads keep both hosts at the limit.
            for (Server server : List.of(first, second)) {
                await(() -> server.jobs().jobMemoryBytes() >= limit, "the limit was not reached");
            }
            slowOfFirst.request("at-the-limit", null);
            slowOfSecond.request("at-the-limit", null);
            for (Server server : List.of(first, second)) {
                await(
                        () -> server.jobs().snapshot().capacityWaiters() == 1,
                        "the receive owner did not wait for job memory");
            }
            for (CompletableFuture<Pong> reply : pending) {
                assertTrue(reply.get(10, TimeUnit.SECONDS).value().length() > REPLY_BYTES);
            }
            assertEquals(1, first.jobs().snapshot().capacityWaiters());
            assertEquals(1, second.jobs().snapshot().capacityWaiters());

            slowOfFirst.read();
            slowOfSecond.read();
            slowOfFirst.awaitReplies(unread + 1);
            slowOfSecond.awaitReplies(unread + 1);
            first.requestPeer("after-a").get(10, TimeUnit.SECONDS);
            second.requestPeer("after-b").get(10, TimeUnit.SECONDS);
            assertEquals(List.of(), recorded());
        }
    }

    @Test
    void oneProcessCompletesManyLargeRepliesOfItsOwnServer() throws Exception {
        int port = freePort();
        try (var host = new Server(0, port, port, false)) {
            List<CompletableFuture<Pong>> pending =
                    IntStream.range(0, BURST)
                            .mapToObj(index -> host.requestPeer("own-" + index))
                            .toList();
            for (CompletableFuture<Pong> reply : pending) {
                assertTrue(reply.get(30, TimeUnit.SECONDS).value().length() > REPLY_BYTES);
            }
            assertEquals(List.of(), recorded());
        }
    }

    @Test
    void repliesThatFillTheJobMemoryGoOutWhenTheClientReadsAgain() throws Exception {
        long limit = 3L * REPLY_BYTES;
        try (var server = new Server(limit);
                var slow = new Client(server.endpoint(), "slow")) {
            slow.requestBurst(null);
            // Wait until the receive owner is already waiting or the handled burst holds far more
            // than the limit in waiting replies.
            long steadyMemory = (BURST / 2L) * 2L * REPLY_BYTES;
            await(
                    () ->
                            server.jobs().snapshot().capacityWaiters() == 1
                                    || (server.handled.get() == BURST
                                            && server.jobs().jobMemoryBytes() >= steadyMemory),
                    "the limit was not reached");
            // The burst may have arrived before the limit was reached. This one finds it reached.
            slow.request("at-the-limit", null);
            await(
                    () -> server.jobs().snapshot().capacityWaiters() == 1,
                    "the receive owner did not wait for job memory");

            slow.read();
            slow.awaitReplies(BURST + 1);
            assertEquals(server.handledNames, slow.replies);
            slow.request("after", null).get(10, TimeUnit.SECONDS);
            assertEquals(List.of(), recorded());
        }
    }

    @Test
    void aHandlerThatEndsAfterTheLimitWasReachedKeepsItsReply() throws Exception {
        long limit = 3L * REPLY_BYTES;
        try (var server = new Server(limit, 0, 0, true);
                var slow = new Client(server.endpoint(), "slow")) {
            List<String> names = slow.requestBurst(null);
            // Every handler is running before the first reply waits.
            await(() -> server.handled.get() == BURST, "the handlers did not start");
            server.gate.complete(null);
            await(() -> server.jobs().jobMemoryBytes() >= limit, "the limit was not reached");

            slow.read();
            slow.awaitReplies(BURST);
            assertEquals(names, slow.replies.stream().sorted().toList());
            assertEquals(List.of(), recorded());
        }
    }

    @Test
    void aClosedConnectionDropsItsRepliesAndTheNextOneGetsOnlyItsOwn() throws Exception {
        try (var server = new Server(0)) {
            var gone = new Client(server.endpoint(), "same-id");
            gone.requestBurst(null);
            await(() -> server.handled.get() == BURST, "the handlers did not run");
            assertTrue(server.waitingReplies() > 0);
            gone.close();

            await(() -> server.jobs().jobMemoryBytes() == 0L, "job memory was not returned");
            awaitEveryReplyEnded();
            List<String> drops = recorded();
            assertFalse(drops.isEmpty());
            assertEveryRequestEndedOnce(BURST);
            assertTrue(drops.stream().allMatch(text -> text.contains("reason=stale_target")));
            assertTrue(drops.stream().allMatch(text -> text.contains("action=drop")));

            try (var next = new Client(server.endpoint(), "same-id")) {
                next.read();
                next.request("next", null).get(10, TimeUnit.SECONDS);
                assertEquals(List.of("next"), next.replies);
            }
        }
    }

    @Test
    void aNewConnectionWithTheSameIdIsServedWhileTheOldOneHasWaitingReplies() throws Exception {
        try (var server = new Server(0);
                var old = new Client(server.endpoint(), "same-id")) {
            old.requestBurst(null);
            await(() -> server.handled.get() == BURST, "the handlers did not run");
            await(() -> server.jobs().jobMemoryBytes() > REPLY_BYTES, "no reply waits");

            try (var next = new Client(server.endpoint(), "same-id")) {
                next.read();
                next.request("next", null).get(10, TimeUnit.SECONDS);
                assertEquals(List.of("next"), next.replies);
            }
            old.close();
            await(() -> server.jobs().jobMemoryBytes() == 0L, "job memory was not returned");
            assertTrue(
                    recorded().stream().allMatch(text -> text.contains("reason=stale_target")),
                    recorded().toString());
        }
    }

    @Test
    void aConnectionThatTakesNoReplyForSixtySecondsEndsAndItsClientReturns() throws Exception {
        Logger runtimeLogger = Logger.getLogger("systems.zlink.framework.runtime");
        List<String> stalledEvents = new CopyOnWriteArrayList<>();
        Handler stalledHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getLevel() == Level.SEVERE
                                && record.getMessage()
                                        .contains(
                                                ZLinkRuntimeEventDispatcher
                                                        .REPLY_WAIT_STALLED_EVENT)) {
                            stalledEvents.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        runtimeLogger.addHandler(stalledHandler);
        try (var server = new Server(0);
                var stuck = new Client(server.endpoint(), "stuck");
                var other = new Client(server.endpoint(), "other")) {
            // None of these requests has a deadline.
            stuck.requestBurst(null);
            await(() -> server.handled.get() == BURST, "the handlers did not run");
            await(() -> server.jobs().jobMemoryBytes() > REPLY_BYTES, "no reply waits");
            other.read();
            server.skippedNanos.addAndGet(TimeUnit.SECONDS.toNanos(30));
            other.request("before", null).get(10, TimeUnit.SECONDS);
            assertEquals(List.of(), recorded());
            assertEquals(List.of(), stalledEvents);

            server.skippedNanos.addAndGet(TimeUnit.SECONDS.toNanos(30));
            await(() -> server.jobs().jobMemoryBytes() == 0L, "the connection did not end");
            await(() -> ends().size() >= BURST + 1, "a reply was neither sent nor dropped");
            assertEveryRequestEndedOnce(BURST + 1);
            List<String> drops = recorded();
            assertFalse(drops.isEmpty());
            assertTrue(drops.size() <= BURST, drops.toString());
            assertTrue(drops.stream().allMatch(text -> text.contains("reason=stale_target")));
            assertEquals(1, stalledEvents.size(), stalledEvents.toString());
            assertTrue(stalledEvents.getFirst().contains("stuck"), stalledEvents.getFirst());
            assertTrue(stalledEvents.getFirst().contains(CHANNEL), stalledEvents.getFirst());
            other.request("after", null).get(10, TimeUnit.SECONDS);

            stuck.readUntilConnectedAgain();
            stuck.request("again", null).get(10, TimeUnit.SECONDS);
            assertEquals("again", stuck.replies.getLast());
            assertEquals(drops, recorded());
            assertEquals(1, stalledEvents.size(), stalledEvents.toString());
        } finally {
            runtimeLogger.removeHandler(stalledHandler);
        }
    }

    @Test
    void onlyADeadlineThatWasAheadTurnsAWaitingReplyIntoAnError() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow");
                var other = new Client(server.endpoint(), "other")) {
            slow.requestBurst(null);
            for (int index = 0; index < 3; index++) {
                slow.request("past-" + index, Instant.now().minusSeconds(60).toString());
            }
            await(() -> server.handled.get() == BURST + 3, "the handlers did not run");
            String deadline = Instant.now().plusMillis(500).toString();
            for (int index = 0; index < 3; index++) {
                slow.request("soon-" + index, deadline);
            }
            await(() -> server.handled.get() == BURST + 6, "the handlers did not run");
            List<String> expected =
                    server.handledNames.stream()
                            .map(
                                    name ->
                                            name.startsWith("soon")
                                                    ? "error:"
                                                            + ZLinkFrameworkErrorKind
                                                                    .DEADLINE_EXCEEDED
                                                    : name)
                            .toList();

            await(() -> dropped.size() == 3, "the late replies were not replaced");
            // A Client that keeps late replies waiting does not stop the others.
            other.read();
            other.request("other", null).get(10, TimeUnit.SECONDS);
            slow.read();
            slow.awaitReplies(expected.size());

            assertEquals(expected, slow.replies);
            List<String> replaced = recorded();
            assertEquals(3, replaced.size(), replaced.toString());
            assertTrue(replaced.stream().allMatch(text -> text.contains("reason=backpressure")));
            await(() -> server.jobs().jobMemoryBytes() == 0L, "job memory was not returned");
        }
    }

    @Test
    void lateRepliesOfAClientThatDoesNotReadKeepLittleMemoryAndOthersAreServed() throws Exception {
        long limit = 8L * REPLY_BYTES;
        try (var server = new Server(limit, 0, 0, true);
                var slow = new Client(server.endpoint(), "slow");
                var other = new Client(server.endpoint(), "other")) {
            other.read();
            Instant deadline = Instant.now().plusSeconds(3);
            slow.requestBurst(deadline.toString());
            // Admit every burst request before any reply waits, so none arrives after its deadline.
            await(() -> server.handled.get() == BURST, "the handlers did not start");
            assertTrue(
                    Instant.now().isBefore(deadline),
                    "burst admission exceeded its deadline before gate release");
            server.gate.complete(null);
            await(() -> server.jobs().jobMemoryBytes() >= limit, "the limit was not reached");

            // Only the replacement returns this memory, because the Client never reads.
            var requests = new ArrayList<CompletableFuture<Void>>();
            awaitReply(server, other, requests, "during", 20);
            await(() -> server.handled.get() == BURST + 1, "a request was not received");
            await(() -> !dropped.isEmpty(), "the replacement did not record a drop");
            for (int index = 0; index < 32; index++) {
                awaitReply(server, other, requests, "after-" + index, 10);
            }
        }
    }

    private void awaitReply(
            Server server,
            Client client,
            List<CompletableFuture<Void>> requests,
            String name,
            int seconds)
            throws Exception {
        var reply = client.request(name, null);
        requests.add(reply);
        try {
            reply.get(seconds, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            var reader = client.reader;
            var stack =
                    Stream.of(reader.getStackTrace())
                            .limit(8)
                            .map(StackTraceElement::toString)
                            .toList();
            String diagnostic =
                    """
                    Timed out waiting for %s after %ds
                    other submitted=%d, completed=%d
                    LargeReply.handle entered=%d, completed=%d, handledCurrent=%s
                    jobMemoryBytes=%d, drops=%d, firstDrop=%s
                    reply-reader alive=%s, state=%s, stack=%s\
                    """
                            .formatted(
                                    name,
                                    seconds,
                                    requests.size(),
                                    requests.stream().filter(CompletableFuture::isDone).count(),
                                    server.handled.get(),
                                    server.completed.get(),
                                    server.handledNames.contains(name),
                                    server.jobs().jobMemoryBytes(),
                                    dropped.size(),
                                    dropped.stream().findFirst().orElse("none"),
                                    reader.isAlive(),
                                    reader.getState(),
                                    stack);
            var failure = new TimeoutException(diagnostic);
            failure.initCause(timeout);
            throw failure;
        }
    }

    @Test
    void aStopSendsTheWaitingRepliesBeforeItsDeadline() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow")) {
            slow.requestBurst(null);
            await(() -> server.handled.get() == BURST, "the handlers did not run");

            var stopped = server.runtime.shutdown(Duration.ofSeconds(30)).toCompletableFuture();
            await(
                    () -> server.runtime.state() != ZLinkFrameworkRuntimeState.SERVING,
                    "the stop did not begin");
            assertFalse(stopped.isDone());
            slow.read();

            slow.awaitReplies(BURST);
            assertEquals(server.handledNames, slow.replies);
            stopped.get(20, TimeUnit.SECONDS);
            assertEquals(List.of(), recorded());
        }
    }

    @Test
    void aStopDropsTheWaitingRepliesAtItsDeadline() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow")) {
            slow.requestBurst(null);
            await(() -> server.handled.get() == BURST, "the handlers did not run");
            assertTrue(server.waitingReplies() > 0);

            server.runtime
                    .shutdown(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .handle((result, failure) -> null)
                    .get(20, TimeUnit.SECONDS);

            awaitEveryReplyEnded();
            List<String> drops = recorded();
            assertFalse(drops.isEmpty());
            assertEveryRequestEndedOnce(BURST);
            assertTrue(drops.stream().allMatch(text -> text.contains("reason=shutdown")));
            assertEquals(0L, server.jobs().jobMemoryBytes());
        }
    }

    @Test
    void aForcedStopDropsTheWaitingRepliesBeforeItClosesASocket() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow")) {
            slow.requestBurst(null);
            await(() -> server.handled.get() == BURST, "the handlers did not run");
            assertTrue(server.waitingReplies() > 0);

            // The first step of a forced stop.
            ZLinkFrameworkRuntimeTestAccess.channels(server.runtime).releaseClientServerWaits();

            assertEquals(0L, server.jobs().jobMemoryBytes());
            awaitEveryReplyEnded();
            List<String> drops = recorded();
            assertFalse(drops.isEmpty());
            assertEveryRequestEndedOnce(BURST);
            assertTrue(drops.stream().allMatch(text -> text.contains("reason=shutdown")));
        }
    }

    @Test
    void channelsThatCloseDropWaitingRepliesAndTheReplyOfAHandlerThatEndsLater() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow")) {
            slow.requestBurst(null);
            slow.request("held", null);
            await(() -> server.handled.get() == BURST + 1, "the handlers did not run");
            assertTrue(server.waitingReplies() > 0);

            // Its deadline passes while a handler still runs.
            ZLinkFrameworkRuntimeTestAccess.channels(server.runtime)
                    .closeAsync(System.nanoTime())
                    .handle((closed, failure) -> null)
                    .toCompletableFuture()
                    .get(20, TimeUnit.SECONDS);
            assertEquals(0L, server.jobs().jobMemoryBytes());
            awaitEveryReplyEnded();
            List<String> drops = recorded();
            assertFalse(drops.isEmpty());
            assertEveryRequestEndedOnce(BURST);

            server.held.complete(null);
            await(() -> dropped.size() == drops.size() + 1, "the late reply was not dropped");
            assertEquals(0L, server.jobs().jobMemoryBytes());
            List<String> afterHeld = recorded();
            assertEveryRequestEndedOnce(BURST + 1);
            assertTrue(
                    afterHeld.stream().allMatch(text -> text.contains("reason=shutdown")),
                    afterHeld.getLast());
        }
    }

    public static final class HeldFilter implements ZLinkHandlerFilter {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();

        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            entered.complete(null);
            return release.thenCompose(ignored -> next.invoke());
        }
    }

    @Test
    void hostRelocationSection14FilterTurn() throws Exception {
        var filter = new HeldFilter();
        try (var server = new Server(0, 0, 0, false, filter);
                var client = new Client(server.endpoint(), "client")) {
            server.replyBytes = 1024;
            client.read();
            try {
                client.request("filtered", null);
                filter.entered.get(5, TimeUnit.SECONDS);
                var channels = ZLinkFrameworkRuntimeTestAccess.channels(server.runtime);
                channels.markClientServerDraining(System.nanoTime());
                channels.releaseClientServerWaits();
                assertEquals(0, server.handled.get());
            } finally {
                filter.release.complete(null);
            }
            client.awaitReplies(1);
            assertEquals(List.of("filtered"), client.replies);
            assertEquals(1, server.handled.get());
        }
    }

    @Test
    void hostRelocationSection14Reply() throws Exception {
        try (var server = new Server(0, 0, 0, true);
                var client = new Client(server.endpoint(), "client")) {
            // Keep the reply below the 64 KiB send budget. This exercises immediate submission,
            // not waiting for more send space after the shutdown deadline.
            server.replyBytes = 1024;
            client.read();
            client.request("held", null);
            await(() -> server.handled.get() == 1, "the handler did not start");

            ZLinkFrameworkRuntimeTestAccess.channels(server.runtime)
                    .markClientServerDraining(System.nanoTime());
            server.held.complete(null);

            client.awaitReplies(1);
            assertEquals(List.of("held"), client.replies);
            assertEquals(List.of(), recorded());
            assertEquals(0L, server.jobs().jobMemoryBytes());
        }
    }

    @Test
    void aReplyThatCannotBeEncodedStillAnswersItsRequest() throws Exception {
        try (var server = new Server(0);
                var client = new Client(server.endpoint(), "client")) {
            client.read();
            client.request(BrokenPing.class, "broken", null).get(10, TimeUnit.SECONDS);
            assertTrue(client.replies.getFirst().startsWith("error:"), client.replies.toString());
            // The Server records the reply after Core took it.
            await(() -> dropped.size() == 1, "the failure was not recorded");
        }
    }

    @Test
    void theReceiveOwnerRestsWhileRepliesWaitAndAfterTheyWentOut() throws Exception {
        try (var server = new Server(0);
                var slow = new Client(server.endpoint(), "slow")) {
            slow.requestBurst(null);
            await(() -> server.jobs().jobMemoryBytes() > REPLY_BYTES, "no reply waits");
            await(() -> server.handled.get() == BURST, "the handlers did not run");
            assertReceiveOwnerRests(server, "while replies wait");

            slow.read();
            slow.awaitReplies(BURST);
            await(() -> server.jobs().jobMemoryBytes() == 0L, "job memory was not returned");
            assertReceiveOwnerRests(server, "after the replies went out");
        }
    }

    @Test
    void theReceiveOwnerRestsWhenNoReplyIsLeft() throws Exception {
        try (var server = new Server(0)) {
            // Every round starts with new waiting replies.
            for (int round = 1; round <= 8; round++) {
                int handled = round * BURST;
                try (var client = new Client(server.endpoint(), "same-id")) {
                    client.requestBurst(null);
                    await(() -> server.handled.get() == handled, "the handlers did not run");
                }
                await(() -> server.jobs().jobMemoryBytes() == 0L, "job memory was not returned");
                // The poll that began before may still run.
                Thread.sleep(300);
                assertReceiveOwnerRests(server, "after the last reply of round " + round);
            }
        }
    }

    /** A readiness that stays set would make its poll return at once and use the whole window. */
    private static void assertReceiveOwnerRests(Server server, String when)
            throws InterruptedException {
        var threads = ManagementFactory.getThreadMXBean();
        long before = receiveOwnerCpuNanos(threads, server.receiveOwnerThreadIds);
        Thread.sleep(500);
        long used = receiveOwnerCpuNanos(threads, server.receiveOwnerThreadIds) - before;
        assertTrue(used < TimeUnit.MILLISECONDS.toNanos(200), when + " it used " + used + " ns");
    }

    private static java.util.Set<Long> channelRuntimeThreadIds() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().equals("zlink-java-channel-runtime"))
                .map(Thread::threadId)
                .collect(java.util.stream.Collectors.toSet());
    }

    private static long receiveOwnerCpuNanos(ThreadMXBean threads, java.util.Set<Long> threadIds) {
        assertFalse(threadIds.isEmpty(), "expected server receive-owner thread");
        long total = 0L;
        for (long id : threadIds) {
            total += Math.max(0L, threads.getThreadCpuTime(id));
        }
        return total;
    }

    private List<String> recorded() {
        ZLinkTelemetryTestFence.awaitIdle();
        return List.copyOf(dropped);
    }

    /** The memory of a reply is returned just before its end is recorded. */
    private void awaitEveryReplyEnded() {
        await(() -> ends().size() >= BURST, "a reply was neither sent nor dropped");
    }

    private void assertEveryRequestEndedOnce(int requests) {
        List<String> ends = ends();
        assertEquals(requests, ends.size());
        assertEquals(requests, ends.stream().distinct().count(), ends.toString());
    }

    /** The flow of each request whose reply was sent or dropped, once for each record of it. */
    private List<String> ends() {
        return Stream.concat(recorded().stream(), List.copyOf(replied).stream())
                .map(ZLinkClientServerReplyWaitTest::flowOf)
                .toList();
    }

    private static String flowOf(String record) {
        var flow = FLOW_ID.matcher(record);
        assertTrue(flow.find(), record);
        return flow.group(1);
    }

    private static void await(BooleanSupplier condition, String message) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() - end < 0L, message);
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private static int freePort() throws IOException {
        try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return socket.getLocalPort();
        }
    }

    /** One host with one handler thread. */
    private static final class Server implements AutoCloseable {
        // In the order in which the handlers ended.
        final List<String> handledNames = new CopyOnWriteArrayList<>();
        final DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        final AtomicInteger handled = new AtomicInteger();
        final AtomicInteger completed = new AtomicInteger();
        volatile int replyBytes = REPLY_BYTES;
        // Time that the monotonic clock of the channels passed without waiting.
        final AtomicLong skippedNanos = new AtomicLong();
        final CompletableFuture<Void> gate = new CompletableFuture<>();
        // The handler of the request "held" ends with this one.
        final CompletableFuture<Void> held = new CompletableFuture<>();
        final ExecutorService handlers =
                Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().factory());
        final ZLinkFrameworkRuntime runtime;
        final java.util.Set<Long> receiveOwnerThreadIds;

        Server(long memoryLimit) {
            this(memoryLimit, 0, 0, false);
        }

        /** A peer port makes this host a Client of the Server on that port too. */
        Server(long memoryLimit, int port, int peerPort, boolean gated) {
            this(memoryLimit, port, peerPort, gated, null);
        }

        Server(long memoryLimit, int port, int peerPort, boolean gated, HeldFilter filter) {
            if (filter != null) options.useFilter(HeldFilter.class);
            if (!gated) gate.complete(null);
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            options.useHandlerExecutor(handlers);
            channel = peerPort == 0 || peerPort == port ? CHANNEL : CHANNEL + port;
            var server = options.addClientServerChannel(channel).server().setBindHost("127.0.0.1");
            server.addRequestHandler(LargeReply.class, Ping.class, Pong.class);
            server.addRequestHandler(BrokenReply.class, BrokenPing.class, BrokenPong.class);
            server.listen(port);
            if (peerPort != 0) {
                peerChannel = peerPort == port ? CHANNEL : CHANNEL + peerPort;
                options.addClientServerChannel(peerChannel)
                        .client()
                        .connect("tcp://127.0.0.1:" + peerPort);
            }
            if (memoryLimit != 0) {
                jobs().configureJobMemoryLimitOnce(OptionalLong.of(memoryLimit * 20L));
            }
            var runtimeThreadsBefore = channelRuntimeThreadIds();
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                            options,
                            new ZLinkSmallSendSpaceBackend(),
                            type ->
                                    type == HeldFilter.class
                                            ? filter
                                            : type == LargeReply.class
                                                    ? new LargeReply(this)
                                                    : type == BrokenReply.class
                                                            ? new BrokenReply()
                                                            : null,
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .channelRequestNanoTime(
                                            () -> System.nanoTime() + skippedNanos.get()));
            var runtimeThreadsAfter = new java.util.HashSet<>(channelRuntimeThreadIds());
            runtimeThreadsAfter.removeAll(runtimeThreadsBefore);
            receiveOwnerThreadIds = java.util.Set.copyOf(runtimeThreadsAfter);
        }

        private String peerChannel;
        private final String channel;

        ZLinkApplicationJobQueue jobs() {
            return options.registration().applicationJobQueue();
        }

        /** How many replies wait, once the only handler thread has handed over all of them. */
        long waitingReplies() throws Exception {
            handlers.submit(() -> {}).get(10, TimeUnit.SECONDS);
            // The job memory of a message is a little more than twice its size.
            return jobs().jobMemoryBytes() / (2L * REPLY_BYTES);
        }

        String endpoint() {
            return runtime.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, channel).endpoint();
        }

        CompletableFuture<Pong> requestPeer(String name) {
            return runtime.client()
                    .requestToChannel(peerChannel, new Ping(name))
                    .timeout(Duration.ofSeconds(40))
                    .submit(Pong.class)
                    .toCompletableFuture();
        }

        @Override
        public void close() {
            gate.complete(null);
            held.complete(null);
            runtime.close();
            handlers.shutdownNow();
        }
    }

    public static final class LargeReply implements ZLinkRequestHandler<Ping, Pong> {
        private final Server server;

        LargeReply(Server server) {
            this.server = server;
        }

        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            server.handledNames.add(request.value());
            server.handled.incrementAndGet();
            var reply = new Pong(request.value() + "|" + "x".repeat(server.replyBytes));
            var end = request.value().equals("held") ? server.held : server.gate;
            return end.thenApply(
                    ignored -> {
                        server.completed.incrementAndGet();
                        return reply;
                    });
        }
    }

    public static final class BrokenReply implements ZLinkRequestHandler<BrokenPing, BrokenPong> {
        @Override
        public CompletionStage<BrokenPong> handle(BrokenPing request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new BrokenPong());
        }
    }

    /** A connection that takes its replies only after {@link #read}. */
    static final class Client implements AutoCloseable {
        final List<String> replies = new CopyOnWriteArrayList<>();
        private final Context context = Zlink.createContext();
        private final DealerSocket dealer;
        // The registered poller owns the completions, so nothing else takes them.
        private final Poller poller = Zlink.createPoller();
        private volatile boolean closed;
        private Thread reader;

        private final String channel;

        Client(String endpoint, String id) throws Exception {
            this(endpoint, CHANNEL, id);
        }

        private Client(Server server, String id) throws Exception {
            this(server.endpoint(), server.channel, id);
        }

        private Client(String endpoint, String channel, String id) throws Exception {
            this.channel = channel;
            context.options().autoHwmEnabled(false);
            dealer = context.createDealerSocket();
            dealer.setRoutingId(RoutingId.from(id));
            dealer.options().recvHwm(64 * 1024);
            dealer.options().recvBuffer(64 * 1024);
            dealer.options().linger(Duration.ZERO);
            poller.add(dealer, 1L, PollEventFlags.POLLCOMPLETION);
            try (SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY)) {
                dealer.connect(endpoint);
                await(() -> monitor.recv(RecvFlags.DONT_WAIT) != null, "no connection");
            }
        }

        List<String> requestBurst(String deadline) {
            List<String> names =
                    IntStream.range(0, BURST).mapToObj("burst-%02d"::formatted).toList();
            names.forEach(name -> request(name, deadline));
            return names;
        }

        CompletableFuture<Void> request(String name, String deadline) {
            return request(Ping.class, name, deadline);
        }

        CompletableFuture<Void> request(Class<?> type, String name, String deadline) {
            var header =
                    new ZLinkChannelEnvelope.Header(
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            channel,
                            type.getSimpleName(),
                            "application/json",
                            UUID.randomUUID().toString(),
                            deadline,
                            null,
                            null,
                            null,
                            null,
                            Map.of(),
                            null,
                            null);
            Message body =
                    Message.from(("{\"value\":\"" + name + "\"}").getBytes(StandardCharsets.UTF_8));
            List<Message> record =
                    ZLinkRecordCodec.channelMessage(ZLinkChannelEnvelope.encode(header, body));
            try {
                return dealer.request()
                        .message(record.getFirst())
                        .timeout(Duration.ofSeconds(50))
                        .submit()
                        .reply()
                        .toCompletableFuture()
                        .thenAccept(this::accept);
            } finally {
                record.forEach(Message::close);
            }
        }

        private void accept(List<Message> parts) {
            try {
                var record = ZLinkChannelEnvelope.decodeRecord(parts, false);
                var failure = ZLinkFrameworkErrorReply.failure(record.header());
                if (failure != null) {
                    replies.add("error:" + failure.kind());
                } else {
                    String text = parts.getLast().toUtf8String();
                    int start = text.indexOf("{\"value\":\"") + 10;
                    replies.add(text.substring(start, text.indexOf('|', start)));
                }
            } finally {
                parts.forEach(Message::close);
            }
        }

        void read() {
            assertNull(reader);
            reader =
                    Thread.ofPlatform()
                            .daemon()
                            .name("reply-reader")
                            .start(
                                    () -> {
                                        var events = new PollEvents(1);
                                        while (!closed) {
                                            poller.wait(events, Duration.ofMillis(20));
                                        }
                                    });
        }

        /** Core connects again by itself once this Client reads and finds the connection ended. */
        void readUntilConnectedAgain() {
            try (SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY)) {
                read();
                await(() -> monitor.recv(RecvFlags.DONT_WAIT) != null, "no second connection");
            }
        }

        void awaitReplies(int count) {
            await(() -> replies.size() >= count, "replies are missing");
        }

        @Override
        public void close() throws InterruptedException {
            if (closed) return;
            closed = true;
            if (reader != null) reader.join();
            poller.close();
            dealer.close();
            context.close();
        }
    }
}
