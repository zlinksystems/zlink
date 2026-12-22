/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.comparison.Comparison.EchoReply;
import systems.zlink.perf.comparison.Comparison.EchoRequest;

/** Shared ROUTER peer harness for Java and Kotlin comparison source contract tests. */
final class ComparisonContractPeer {
    private static final String RUN_ID = "run-contract";
    private static final String CELL_ID = "stream-clientserver-comparison/1024/contract";

    /** For what must happen. */
    private static final Duration ARRIVAL = Duration.ofSeconds(5);

    private ComparisonContractPeer() {}

    static void assertOutOfOrderRepliesValidate(String mainClass) throws Exception {
        try (var context = Comparison.createContext();
                var router = context.createRouterSocket()) {
            router.bind("tcp://127.0.0.1:*");
            try (var source = launchSource(mainClass, router.options().lastEndpoint())) {
                source.authorize();
                expectControl(router, "!start " + RUN_ID + " 1");
                HeldRequest first = receiveData(router, ARRIVAL);
                assertTrue(first != null, "did not receive first request");
                HeldRequest second = receiveData(router, ARRIVAL);
                assertTrue(
                        second != null,
                        "source waited for first reply before issuing second request");
                // Reply to the second request first so the reused DTO has already advanced.
                sendEcho(router, second, null);
                sendEcho(router, first, null);
                drainToStop(router, 2);
                var result = Comparison.JSON.readTree(source.awaitSuccess());
                assertEquals(0, result.get("errors").intValue());
                assertTrue(result.get("sourceCpuSeconds").doubleValue() > 0, result::toString);
            }
        }
    }

    static void assertWrongSequenceReplyFails(String mainClass) throws Exception {
        try (var context = Comparison.createContext();
                var router = context.createRouterSocket()) {
            router.bind("tcp://127.0.0.1:*");
            try (var source = launchSource(mainClass, router.options().lastEndpoint())) {
                source.authorize();
                expectControl(router, "!start " + RUN_ID + " 1");
                HeldRequest first = receiveData(router, ARRIVAL);
                assertTrue(first != null, "did not receive first request");
                sendEcho(router, first, "999");
                // Keep reading like the real target: the source closes after its queued requests leave.
                long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
                while (source.isAlive() && System.nanoTime() < deadline) {
                    receiveAny(router, Duration.ofMillis(50));
                }
                ProcessOutcome outcome = source.awaitExit();
                assertNotEquals(0, outcome.exitCode, "wrong-sequence reply should fail source");
                assertTrue(
                        outcome.stderr.contains("invalid reply identity or payload"),
                        () -> "unexpected stderr: " + outcome.stderr);
            }
        }
    }

    static void assertWarmupWaitsForRemainingReplies(String mainClass) throws Exception {
        try (var context = Comparison.createContext();
                var router = context.createRouterSocket()) {
            router.bind("tcp://127.0.0.1:*");
            try (var source = launchSource(mainClass, router.options().lastEndpoint())) {
                source.authorize();
                expectControl(router, "!start " + RUN_ID + " 1");
                // Warmup is 1 s; the source exposes no end-of-window signal over DEALER/ROUTER.
                long holdUntil = System.nanoTime() + Duration.ofMillis(1250).toNanos();
                List<HeldRequest> held = new ArrayList<>();
                while (System.nanoTime() < holdUntil) {
                    long remainingMs =
                            Math.max(
                                    1L,
                                    TimeUnit.NANOSECONDS.toMillis(holdUntil - System.nanoTime()));
                    HeldRequest incoming = receiveAny(router, Duration.ofMillis(remainingMs));
                    if (incoming == null) {
                        break;
                    }
                    if (incoming.isControl()) {
                        fail("warmup sent barrier before held reply arrived: " + incoming.text());
                    }
                    held.add(incoming);
                }
                assertFalse(held.isEmpty(), "did not receive any warmup request");
                for (HeldRequest request : held) {
                    sendEcho(router, request, null);
                }
                drainToStop(router, held.size());
                var result = Comparison.JSON.readTree(source.awaitSuccess());
                assertEquals(0, result.get("errors").intValue());
                assertTrue(result.get("sourceCpuSeconds").doubleValue() > 0, result::toString);
            }
        }
    }

    private static void drainToStop(RouterSocket router, long alreadyReplied) throws IOException {
        long warmupTotal = alreadyReplied;
        long total = alreadyReplied;
        boolean resetSeen = false;
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            HeldRequest incoming = receiveAny(router, Duration.ofSeconds(2));
            if (incoming == null) {
                continue;
            }
            if (incoming.isControl()) {
                String text = incoming.text();
                if (text.startsWith("!reset ")) {
                    long expected = Long.parseLong(text.substring("!reset ".length()));
                    while (warmupTotal < expected && System.nanoTime() < deadline) {
                        HeldRequest extra = receiveData(router, Duration.ofSeconds(2));
                        if (extra == null) continue;
                        sendEcho(router, extra, null);
                        warmupTotal++;
                        total++;
                    }
                    assertEquals(expected, warmupTotal, "warmup reply count mismatch");
                    sendOk(router, incoming);
                    resetSeen = true;
                } else if (text.startsWith("!stop ")) {
                    assertTrue(resetSeen, "!stop arrived before !reset");
                    long expected = Long.parseLong(text.substring("!stop ".length()));
                    while (total < expected && System.nanoTime() < deadline) {
                        HeldRequest extra = receiveData(router, Duration.ofSeconds(2));
                        if (extra == null) continue;
                        sendEcho(router, extra, null);
                        total++;
                    }
                    assertEquals(expected, total, "total reply count mismatch");
                    sendOk(router, incoming);
                    return;
                } else {
                    fail("unexpected control message: " + text);
                }
            } else {
                sendEcho(router, incoming, null);
                if (!resetSeen) {
                    warmupTotal++;
                }
                total++;
            }
        }
        fail("timed out waiting for !stop");
    }

    private static void expectControl(RouterSocket router, String expected) {
        HeldRequest incoming = receiveAny(router, ARRIVAL);
        assertTrue(incoming != null && incoming.isControl(), "did not receive control: " + expected);
        assertEquals(expected, incoming.text());
        sendOk(router, incoming);
    }

    private static HeldRequest receiveData(RouterSocket router, Duration wait) {
        HeldRequest incoming = receiveAny(router, wait);
        if (incoming == null) {
            return null;
        }
        assertFalse(incoming.isControl(), () -> "unexpected control: " + incoming.text());
        return incoming;
    }

    private static HeldRequest receiveAny(RouterSocket router, Duration wait) {
        router.options().recvTimeout(wait);
        try (var envelope = new Received()) {
            if (!router.recv(envelope, RecvFlags.NONE)) {
                return null;
            }
            byte[] body = envelope.singlePartOrThrow().data();
            RoutingId rid = envelope.getRoutingId().orElseThrow();
            ReplyToken token = envelope.replyToken().orElseThrow();
            return new HeldRequest(rid, token, body);
        } catch (ZlinkRecvException error) {
            // A receive timeout is an error with the NO_DATA result.
            if (error.getResult() != RecvResult.NO_DATA) throw error;
            return null;
        }
    }

    private static void sendOk(RouterSocket router, HeldRequest control) {
        try (var ok = Message.from("OK")) {
            router.reply(control.rid, control.token).message(ok).submit();
        }
    }

    private static void sendEcho(
            RouterSocket router, HeldRequest held, String overrideSequence) throws IOException {
        EchoRequest request = Comparison.JSON.readValue(held.body, EchoRequest.class);
        EchoReply reply =
                overrideSequence == null
                        ? request.reply(Long.toString(System.nanoTime()), "test-clock")
                        : new EchoReply(
                                request.runId(),
                                request.cellId(),
                                request.resetSeq(),
                                request.phase(),
                                request.clientId(),
                                overrideSequence,
                                request.correlationId(),
                                Long.toString(System.nanoTime()),
                                "test-clock",
                                request.payload());
        try (var message = Message.from(Comparison.JSON.writeValueAsBytes(reply))) {
            router.reply(held.rid, held.token).message(message).submit();
        }
    }

    private static SourceProcess launchSource(String mainClass, String endpoint) throws IOException {
        String javaBin = ProcessHandle.current().info().command().orElse("java");
        var builder =
                new ProcessBuilder(
                        javaBin,
                        "-cp",
                        System.getProperty("java.class.path"),
                        "--enable-native-access=ALL-UNNAMED",
                        mainClass,
                        "request",
                        "1024",
                        "1",
                        "1",
                        "1",
                        "3000",
                        endpoint,
                        RUN_ID,
                        CELL_ID);
        return new SourceProcess(builder.start());
    }

    private record HeldRequest(RoutingId rid, ReplyToken token, byte[] body) {
        boolean isControl() {
            return body.length > 0 && body[0] == '!';
        }

        String text() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }

    private record ProcessOutcome(int exitCode, String stdout, String stderr) {}

    private static final class SourceProcess implements AutoCloseable {
        private final Process process;
        private final BufferedReader stdout;
        private final BufferedReader stderr;
        private final BufferedWriter stdin;

        SourceProcess(Process process) {
            this.process = process;
            this.stdout =
                    new BufferedReader(
                            new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
            this.stderr =
                    new BufferedReader(
                            new InputStreamReader(process.getErrorStream(), StandardCharsets.UTF_8));
            this.stdin =
                    new BufferedWriter(
                            new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
        }

        void authorize() throws IOException {
            String ready = stdout.readLine();
            assertTrue(ready != null && ready.contains("loadedCoreFile"), () -> "bad ready: " + ready);
            stdin.write("START\n");
            stdin.flush();
        }

        boolean isAlive() {
            return process.isAlive();
        }

        String awaitSuccess() throws Exception {
            ProcessOutcome outcome = awaitExit();
            assertEquals(0, outcome.exitCode, () -> "source failed: " + outcome.stderr);
            String[] lines = outcome.stdout.strip().split("\\R");
            return lines[lines.length - 1];
        }

        ProcessOutcome awaitExit() throws Exception {
            boolean exited = process.waitFor(8, TimeUnit.SECONDS);
            if (!exited) {
                process.destroyForcibly();
                process.waitFor(2, TimeUnit.SECONDS);
                fail("source process did not exit within timeout");
            }
            return new ProcessOutcome(process.exitValue(), readAll(stdout), readAll(stderr));
        }

        private static String readAll(BufferedReader reader) throws IOException {
            StringBuilder text = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                text.append(line).append('\n');
            }
            return text.toString();
        }

        @Override
        public void close() {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }
}
