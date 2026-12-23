/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.comparison.Comparison.EchoReply;
import systems.zlink.perf.comparison.Comparison.EchoRequest;
import systems.zlink.perf.comparison.Comparison.Handling;
import systems.zlink.perf.comparison.Comparison.PeerWindow;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** The contract of both target handlings, run against the Java and the Kotlin target. */
abstract class TargetHandlingContract {
    private static final String RUN_ID = "run-handling";
    private static final String CELL_ID = "stream-clientserver-comparison/16/handling";
    private static final int SIZE = 16;
    private static final int CPUS = Runtime.getRuntime().availableProcessors();

    /** For what must happen. */
    private static final long ARRIVAL_SECONDS = 5;

    /** For what must not happen. */
    private static final long QUIET_MILLIS = 300;

    interface Handler {
        void handle(Received envelope) throws Exception;
    }

    abstract String mainClass();

    abstract Map<String, ?> serve(
            RouterSocket socket,
            Context context,
            PeerWindow window,
            Handler handler,
            Consumer<Throwable> workerFailed)
            throws Exception;

    abstract void handle(
            RouterSocket socket,
            String mode,
            String cell,
            String payload,
            PeerWindow window,
            Received envelope)
            throws Exception;

    @ParameterizedTest(name = "{displayName} {0}")
    @EnumSource(Handling.class)
    void everyMessageIsHandledAndCountedOnce(Handling handling) throws Exception {
        int threads = handling == Handling.WORKERS ? CPUS : 1;
        int streams = 8;
        int warmup = streams * 50;
        int measured = threads * 500;
        var handled = new ConcurrentHashMap<String, Integer>();
        var threadOrder = new AtomicInteger();
        var delayMillis = ThreadLocal.withInitial(() -> threadOrder.getAndIncrement() % 4);
        var finishing = new AtomicInteger();
        try (var session = new Session(handling, "request")) {
            session.start(
                    streams,
                    envelope -> {
                        var request = parse(envelope);
                        handled.merge(request.correlationId(), 1, Integer::sum);
                        session.handle(envelope);
                        if (request.phase().equals("warmup")) {
                            Thread.sleep(delayMillis.get());
                        } else {
                            // Every thread finishes at the same moment, so a lost count shows up.
                            int round = finishing.getAndIncrement() / threads;
                            while (finishing.get() < (round + 1) * threads) Thread.yield();
                        }
                    });
            var replies = new ArrayList<CompletableFuture<EchoReply>>();
            for (int i = 0; i < warmup; i++)
                replies.add(session.request("warmup", i % streams, 1 + i / streams));
            session.expectOk("!reset " + warmup);
            for (int i = 0; i < measured; i++)
                replies.add(session.request("measured", i % streams, 51 + i / streams));
            // The threads meet 500 times first, which takes long on a busy machine with many CPUs.
            assertEquals(
                    "OK",
                    session.control("!stop " + (warmup + measured)).get(60, TimeUnit.SECONDS),
                    "answer to !stop");

            var answered = new ConcurrentHashMap<String, Integer>();
            for (var reply : replies)
                answered.merge(arrives(reply, "echo reply").correlationId(), 1, Integer::sum);
            assertEquals(warmup + measured, answered.size(), "distinct answers");
            assertEquals(warmup + measured, handled.size(), "distinct handled messages");
            assertTrue(handled.values().stream().allMatch(count -> count == 1), "handled twice");

            Map<String, ?> result = arrives(session.result, "target result");
            assertEquals((long) warmup + measured, result.get("peerFramesTotal"));
            assertEquals((long) measured, result.get("peerFramesReceived"));
            assertEquals(handling.label, result.get("targetHandling"));
            if (handling == Handling.WORKERS) {
                assertEquals(CPUS, result.get("targetWorkers"));
                assertEquals(128 * CPUS, result.get("targetQueueLimit"));
            } else {
                assertEquals(0, result.get("targetWorkers"));
                assertTrue(result.containsKey("targetQueueLimit"));
                assertNull(result.get("targetQueueLimit"));
            }
        }
    }

    @ParameterizedTest(name = "{displayName} {0}")
    @EnumSource(Handling.class)
    void barrierWaitsForAMessageBeingHandled(Handling handling) throws Exception {
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var session = new Session(handling, "send")) {
            session.start(1, holdThird(session, held, release));
            for (int serial = 1; serial <= 3; serial++) session.send("warmup", 0, serial);
            assertTrue(held.await(ARRIVAL_SECONDS, TimeUnit.SECONDS), "third message arrived");
            var reset = session.control("!reset 3");
            assertQuiet(reset, "!reset 3 was answered while message 3 was being handled");
            release.countDown();
            assertEquals("OK", arrives(reset, "answer to !reset 3 after message 3 finished"));
            session.expectOk("!stop 3");
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "{displayName} {0}")
    @EnumSource(Handling.class)
    void aMessageBeingHandledCountsAgainstTheBarrier(Handling handling) throws Exception {
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var session = new Session(handling, "send")) {
            session.start(1, holdThird(session, held, release));
            for (int serial = 1; serial <= 3; serial++) session.send("warmup", 0, serial);
            assertTrue(held.await(ARRIVAL_SECONDS, TimeUnit.SECONDS), "third message arrived");
            // Let the first two finish, so a target that does not wait sees the total it was told.
            Thread.sleep(QUIET_MILLIS);
            var reset = session.control("!reset 2");
            assertQuiet(reset, "!reset 2 was answered while message 3 was being handled");
            release.countDown();
            session.expectServeFailure("target validated more operations than source submitted");
            assertFalse(reset.isDone(), "a rejected barrier was answered");
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "{displayName} {0}")
    @EnumSource(Handling.class)
    void barrierWaitsForMissingMessagesAndRejectsExtraOnes(Handling handling) throws Exception {
        try (var session = new Session(handling, "send")) {
            session.start(1, session::handle);
            session.send("warmup", 0, 1);
            session.send("warmup", 0, 2);
            var reset = session.control("!reset 3");
            assertQuiet(reset, "!reset 3 was answered after 2 messages");
            session.send("warmup", 0, 3);
            assertEquals("OK", arrives(reset, "answer to !reset 3 after message 3 arrived"));
            session.send("measured", 0, 4);
            var stop = session.control("!stop 3");
            session.expectServeFailure("target validated more operations than source submitted");
            assertFalse(stop.isDone(), "a rejected barrier was answered");
        }
    }

    @ParameterizedTest(name = "{displayName} {0}")
    @EnumSource(Handling.class)
    void receivingStopsAtTheLimitWhileHandlingIsBlocked(Handling handling) throws Exception {
        int limit = handling == Handling.WORKERS ? 128 * CPUS : 1;
        int messages = limit + 50;
        var release = new CountDownLatch(1);
        try (var session = new Session(handling, "send")) {
            session.start(
                    1,
                    envelope -> {
                        release.await();
                        session.handle(envelope);
                    });
            int before = session.received.get();
            for (int serial = 1; serial <= messages; serial++) session.send("warmup", 0, serial);
            awaitTrue(
                    () -> session.received.get() - before >= limit,
                    () -> "received " + (session.received.get() - before) + " of " + limit);
            Thread.sleep(QUIET_MILLIS);
            assertEquals(limit, session.received.get() - before, "received while blocked");
            release.countDown();
            session.expectOk("!reset " + messages);
            session.expectOk("!stop " + messages);
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "{displayName} {0}")
    @EnumSource(Handling.class)
    void anInvalidMessageEndsTheTargetProcess(Handling handling, @TempDir Path folder)
            throws Exception {
        File errors = folder.resolve("stderr").toFile();
        Process target = launch(errors, "send", "16", RUN_ID, CELL_ID, handling.label);
        try (var output = target.inputReader();
                var context = Comparison.createContext();
                var client = new Client(context)) {
            String ready = output.readLine();
            assertTrue(ready != null, () -> "no ready record: " + read(errors));
            client.connect(Comparison.JSON.readTree(ready).get("endpoint").asText());
            assertEquals("OK", arrives(client.control("!start " + RUN_ID + " 1"), "start answer"));
            // Stream 1 does not exist: only stream 0 was started.
            client.send("warmup", 1, 1);
            assertTrue(
                    target.waitFor(ARRIVAL_SECONDS, TimeUnit.SECONDS),
                    () -> "target still runs; stderr: " + read(errors));
            assertNotEquals(0, target.exitValue());
            String reason = read(errors);
            assertTrue(reason.contains("invalid request identity or payload"), reason);
            assertNull(output.readLine(), "a failed target printed a result");
        } finally {
            target.destroyForcibly();
        }
    }

    @ParameterizedTest(name = "{displayName} {0}")
    @ValueSource(strings = {"", "worker", "WORKERS"})
    void anUnknownHandlingIsRejected(String handling, @TempDir Path folder) throws Exception {
        assertRejected(folder, "unknown target handling", RUN_ID, CELL_ID, handling);
    }

    @Test
    void aMissingHandlingIsRejected(@TempDir Path folder) throws Exception {
        assertRejected(folder, "run and cell IDs and a handling", RUN_ID, CELL_ID);
    }

    private void assertRejected(Path folder, String reason, String... identity) throws Exception {
        File errors = folder.resolve("stderr").toFile();
        var arguments = new ArrayList<>(List.of("send", "16"));
        arguments.addAll(List.of(identity));
        Process target = launch(errors, arguments.toArray(String[]::new));
        try (var output = target.inputReader()) {
            assertNull(output.readLine(), "a rejected target became ready");
            assertTrue(target.waitFor(ARRIVAL_SECONDS, TimeUnit.SECONDS), "target still runs");
            assertNotEquals(0, target.exitValue());
            assertTrue(read(errors).contains(reason), () -> read(errors));
        } finally {
            target.destroyForcibly();
        }
    }

    private static Handler holdThird(Session session, CountDownLatch held, CountDownLatch release) {
        return envelope -> {
            if (parse(envelope).sequence().equals("3")) {
                held.countDown();
                release.await();
            }
            session.handle(envelope);
        };
    }

    private Process launch(File errors, String... arguments) throws IOException {
        var command =
                new ArrayList<>(
                        List.of(
                                ProcessHandle.current().info().command().orElse("java"),
                                "-cp",
                                System.getProperty("java.class.path"),
                                "--enable-native-access=ALL-UNNAMED",
                                mainClass()));
        command.addAll(List.of(arguments));
        return new ProcessBuilder(command).redirectError(errors).start();
    }

    private static EchoRequest parse(Received envelope) throws IOException {
        return Comparison.JSON.readValue(envelope.singlePartOrThrow().data(), EchoRequest.class);
    }

    private static String read(File file) {
        try {
            return Files.readString(file.toPath());
        } catch (IOException error) {
            return error.toString();
        }
    }

    private static <T> T arrives(CompletableFuture<T> future, String what) throws Exception {
        try {
            return future.get(ARRIVAL_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException error) {
            return fail(what + " did not arrive within " + ARRIVAL_SECONDS + " s");
        }
    }

    private static void assertQuiet(CompletableFuture<?> future, String message)
            throws InterruptedException {
        Thread.sleep(QUIET_MILLIS);
        assertFalse(future.isDone(), message);
    }

    private static void awaitTrue(
            BooleanSupplier condition, java.util.function.Supplier<String> message)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(ARRIVAL_SECONDS);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        assertTrue(condition.getAsBoolean(), message);
    }

    /** A DEALER client. Its own thread waits on the poller, which completes the operations. */
    private static final class Client implements AutoCloseable {
        private final DealerSocket socket;
        private final Thread progress;
        private volatile boolean closing;

        Client(Context context) {
            socket = context.createDealerSocket();
            // Registered here: a request needs the poller to own the completions already.
            var poller = Zlink.createPoller();
            poller.add(socket, 0, PollEventFlags.POLLCOMPLETION);
            progress = Thread.ofPlatform().daemon().start(() -> complete(poller));
        }

        private void complete(Poller poller) {
            try (poller) {
                var events = new PollEvents(1);
                while (!closing) poller.wait(events, Duration.ofMillis(10));
            }
        }

        void connect(String endpoint) {
            socket.connect(endpoint);
        }

        void send(String phase, int stream, long serial) throws IOException {
            try (var message = message(phase, stream, serial)) {
                socket.send().message(message).submit();
            }
        }

        CompletableFuture<EchoReply> request(String phase, int stream, long serial)
                throws IOException {
            try (var message = message(phase, stream, serial)) {
                return submit(message)
                        .thenApply(
                                body -> {
                                    try {
                                        return Comparison.JSON.readValue(body, EchoReply.class);
                                    } catch (IOException error) {
                                        throw new java.io.UncheckedIOException(error);
                                    }
                                });
            }
        }

        CompletableFuture<String> control(String text) {
            try (var message = Message.from(text)) {
                return submit(message);
            }
        }

        private CompletableFuture<String> submit(Message message) {
            return socket.request()
                    .message(message)
                    .timeout(Duration.ofSeconds(60))
                    .submit()
                    .reply()
                    .thenApply(
                            parts -> {
                                try {
                                    return parts.getFirst().toUtf8String();
                                } finally {
                                    parts.forEach(Message::close);
                                }
                            })
                    .toCompletableFuture();
        }

        private static Message message(String phase, int stream, long serial) throws IOException {
            return Message.from(
                    Comparison.JSON.writeValueAsBytes(
                            EchoRequest.create(
                                    RUN_ID,
                                    CELL_ID,
                                    phase,
                                    stream,
                                    serial,
                                    "1",
                                    "test-clock",
                                    Comparison.payload(SIZE))));
        }

        @Override
        public void close() throws InterruptedException {
            closing = true;
            progress.join();
            socket.close();
        }
    }

    /** One in-process target on its own receive thread, and one client. */
    private final class Session implements AutoCloseable {
        private final Context context = Comparison.createContext();
        private final RouterSocket router = context.createRouterSocket();
        private final Client client = new Client(context);
        private final PeerWindow window;
        private final String mode;
        private final String payload = Comparison.payload(SIZE);
        final AtomicInteger received = new AtomicInteger();
        final CompletableFuture<Map<String, ?>> result = new CompletableFuture<>();

        Session(Handling handling, String mode) {
            this.mode = mode;
            window = new PeerWindow(SIZE, RUN_ID, handling);
            router.options().recvTimeout(Duration.ofMillis(-1));
            router.bind("tcp://127.0.0.1:*");
            client.connect(router.options().lastEndpoint());
        }

        void start(int streams, Handler handler) throws Exception {
            Thread.ofPlatform()
                    .daemon()
                    .start(
                            () -> {
                                try {
                                    result.complete(
                                            serve(
                                                    countingReceives(),
                                                    context,
                                                    window,
                                                    handler,
                                                    result::completeExceptionally));
                                } catch (Throwable error) {
                                    result.completeExceptionally(error);
                                }
                            });
            expectOk("!start " + RUN_ID + " " + streams);
        }

        private RouterSocket countingReceives() {
            return (RouterSocket)
                    Proxy.newProxyInstance(
                            RouterSocket.class.getClassLoader(),
                            new Class<?>[] {RouterSocket.class},
                            (proxy, method, arguments) -> {
                                try {
                                    Object value = method.invoke(router, arguments);
                                    if (method.getName().equals("recv")) received.incrementAndGet();
                                    return value;
                                } catch (InvocationTargetException error) {
                                    throw error.getCause();
                                }
                            });
        }

        void handle(Received envelope) throws Exception {
            TargetHandlingContract.this.handle(router, mode, CELL_ID, payload, window, envelope);
        }

        void send(String phase, int stream, long serial) throws IOException {
            client.send(phase, stream, serial);
        }

        CompletableFuture<EchoReply> request(String phase, int stream, long serial)
                throws IOException {
            return client.request(phase, stream, serial);
        }

        CompletableFuture<String> control(String text) {
            return client.control(text);
        }

        void expectOk(String control) throws Exception {
            assertEquals("OK", arrives(client.control(control), "answer to " + control));
        }

        void expectServeFailure(String reason) {
            var error =
                    assertThrows(
                            ExecutionException.class,
                            () -> result.get(ARRIVAL_SECONDS, TimeUnit.SECONDS));
            assertEquals(reason, error.getCause().getMessage());
        }

        @Override
        public void close() throws Exception {
            // A target that did not end still uses the router; its daemon threads end with the JVM.
            if (!result.isDone()) return;
            client.close();
            router.close();
            context.close();
        }
    }
}
