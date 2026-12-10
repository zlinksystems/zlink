/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.StreamPacket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.StreamRecvMode;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfStopToken;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PerfMultiStreamTest {
    private static final int TIMEOUT_MS = 10_000;
    private static final int NO_DATA_MS = 200;
    private static final int CLIENTS = 2;
    private static final int PRESSURE_BODY_SIZE = 16384;
    private static final int PRESSURE_RECORDS = 64;
    private static final int PRESSURE_SEND_HWM = 8192;
    private static final int PRESSURE_BUFFER_SIZE = 4096;
    // PERF_MULTI_TEST_POLICY.md and run_benchmarks.sh default shutdown budget.
    private static final int SERVER_SHUTDOWN_TIMEOUT_MS = 5000;
    private static final int SHORT_DRAIN_MS = 300;

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4})
    void fifoStopsAtTargetAndResumesAfterRealWritableWithoutLossOrDuplicates(int target)
            throws Exception {
        try (var context = Zlink.createContext();
             var server = context.createStreamSocket();
             var peer = new Socket();
             var received = new StreamPacket()) {
            context.options().autoHwmEnabled(false);
            server.options().recvMode(StreamRecvMode.PACKET);
            server.options().sendHwm(PRESSURE_SEND_HWM);
            server.options().sendBuffer(PRESSURE_BUFFER_SIZE);
            server.bind("tcp://127.0.0.1:0");
            peer.setReceiveBufferSize(PRESSURE_BUFFER_SIZE);
            connect(peer, server.options().lastEndpoint());
            try (var poller = PerfSocketPollSet.fromSockets(List.of(server),
                    PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION)) {
                byte[] probe = frame(new byte[0], new byte[] {1});
                peer.getOutputStream().write(probe);
                assertEquals(1, poller.poll(TIMEOUT_MS));
                assertTrue(poller.readyHasEventAt(0, PollEventFlags.POLLIN));
                assertTrue(server.recvPacket(received, RecvFlags.DONT_WAIT));
                var route = received.routingId().orElseThrow();
                poller.setEvents(0, PollEventFlags.POLLCOMPLETION);

                // Synthetic ingress provides enough records to exercise HWM
                // even with the TCP peer withholding reads.
                int recordCount = PRESSURE_RECORDS;
                int bodySize = PRESSURE_BODY_SIZE;
                int[] pulled = {0};
                int[] firstPressure = {-1};
                int[] submissions = {0};
                try (var dispatcher = new PerfMultiStream.EchoDispatcher(target,
                        new AtomicBoolean(), () -> {
                            if (pulled[0] == recordCount) {
                                return null;
                            }
                            byte[] body = ByteBuffer.allocate(bodySize).putInt(pulled[0]++).array();
                            return new PerfMultiStream.PendingEcho(route,
                                Message.from(frame(new byte[0], body)));
                        }, echo -> {
                            int sequence = submissions[0]++;
                            var submission = server.send(echo.routingId()).message(echo.frame()).submit();
                            if (submission.result() == SubmitResult.BACKPRESSURED
                                    && firstPressure[0] < 0) {
                                firstPressure[0] = sequence;
                            }
                            return submission;
                        })) {
                    dispatcher.drainReady();
                    assertTrue(firstPressure[0] >= 0, "native STREAM never backpressured");
                    assertFalse(dispatcher.hasRoom());
                    assertEquals(firstPressure[0] + target, pulled[0]);
                    dispatcher.drainReady();
                    assertEquals(firstPressure[0] + target, pulled[0]);
                    assertEquals(firstPressure[0] + 1, submissions[0]);

                    CompletableFuture<Void> wire = CompletableFuture.runAsync(() ->
                        verifySequence(peer, recordCount, bodySize));
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
                    while (!wire.isDone()) {
                        assertTrue(System.nanoTime() < deadline, "FIFO did not resume");
                        poller.poll(NO_DATA_MS);
                        dispatcher.submitQueued();
                        dispatcher.drainReady();
                    }
                    assertEquals(recordCount, pulled[0]);
                    assertEquals(recordCount, submissions[0]);
                    wire.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
                }
            }
        }
    }

    @Test
    void disconnectedPendingRouteReleasesFifoAndOtherRouteKeepsEchoing() throws Exception {
        try (var context = Zlink.createContext();
             var server = context.createStreamSocket();
             var blocked = new Socket();
             var healthy = new Socket();
             var received = new StreamPacket()) {
            context.options().autoHwmEnabled(false);
            server.options().recvMode(StreamRecvMode.PACKET);
            server.options().sendHwm(PRESSURE_SEND_HWM);
            server.options().sendBuffer(PRESSURE_BUFFER_SIZE);
            server.bind("tcp://127.0.0.1:0");
            String endpoint = server.options().lastEndpoint();
            blocked.setReceiveBufferSize(PRESSURE_BUFFER_SIZE);
            connect(blocked, endpoint);
            connect(healthy, endpoint);
            try (var poller = PerfSocketPollSet.fromSockets(List.of(server),
                    PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
                 var monitor = server.monitorOpen(MonitorEventType.DISCONNECTED);
                 var monitorPoller = Zlink.createPoller()) {
                monitorPoller.add(monitor, 1, PollEventFlags.POLLIN);
                byte[] probe = frame(new byte[0], new byte[] {1});
                blocked.getOutputStream().write(probe);
                assertEquals(1, poller.poll(TIMEOUT_MS));
                assertTrue(server.recvPacket(received, RecvFlags.DONT_WAIT));
                var staleRoute = received.routingId().orElseThrow();
                poller.setEvents(0, PollEventFlags.POLLCOMPLETION);

                byte[] pressureFrame = frame(new byte[0], new byte[PRESSURE_BODY_SIZE]);
                byte[] healthyFrame = frame(new byte[] {2}, new byte[] {3, 4});
                var ingress = new ArrayDeque<PerfMultiStream.PendingEcho>();
                var pending = new ArrayList<CompletableFuture<Void>>();
                var immediateFailures = new ArrayList<ZlinkSubmitException>();
                try (var dispatcher = new PerfMultiStream.EchoDispatcher(CLIENTS,
                        new AtomicBoolean(), ingress::pollFirst, echo -> {
                            try {
                                var submission = server.send(echo.routingId()).message(echo.frame()).submit();
                                if (submission.result() == SubmitResult.BACKPRESSURED) {
                                    pending.add(submission.admitted().toCompletableFuture());
                                }
                                return submission;
                            } catch (ZlinkSubmitException failure) {
                                immediateFailures.add(failure);
                                throw failure;
                            }
                        })) {
                    for (int sent = 0; sent < PRESSURE_RECORDS && pending.isEmpty(); sent++) {
                        ingress.addLast(new PerfMultiStream.PendingEcho(staleRoute,
                            Message.from(pressureFrame)));
                        dispatcher.drainReady();
                    }
                    assertEquals(1, pending.size(), "native STREAM never backpressured");
                    var admission = pending.getFirst();
                    assertFalse(admission.isDone());
                    ingress.addLast(new PerfMultiStream.PendingEcho(staleRoute,
                        Message.from(pressureFrame)));
                    dispatcher.drainReady();
                    assertFalse(dispatcher.hasRoom());
                    assertFalse(admission.isDone());

                    // Wait for the server to observe the disconnect before driving admission.
                    blocked.setSoLinger(true, 0);
                    blocked.close();
                    assertEquals(1, monitorPoller.wait(new PollEvents(1),
                        Duration.ofMillis(TIMEOUT_MS)));
                    assertEquals(MonitorEventType.DISCONNECTED,
                        monitor.recv(RecvFlags.DONT_WAIT).event());
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
                    while (!admission.isDone()) {
                        long remaining = deadline - System.nanoTime();
                        assertTrue(remaining > 0, "disconnect did not settle admission");
                        poller.poll((int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));
                    }
                    var terminal = assertThrows(CompletionException.class, admission::join);
                    var error = assertInstanceOf(ZlinkSubmitException.class, terminal.getCause());
                    assertDisconnected(error);

                    // The second queued packet hits the same route after it has closed.
                    dispatcher.submitQueued();
                    assertEquals(1, immediateFailures.size());
                    assertDisconnected(immediateFailures.getFirst());
                    assertTrue(dispatcher.hasRoom());

                    poller.setEvents(0, PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
                    healthy.getOutputStream().write(healthyFrame);
                    assertEquals(1, poller.poll(TIMEOUT_MS));
                    assertTrue(poller.readyHasEventAt(0, PollEventFlags.POLLIN));
                    assertTrue(server.recvPacket(received, RecvFlags.DONT_WAIT));
                    var healthyRoute = received.routingId().orElseThrow();
                    ingress.addLast(new PerfMultiStream.PendingEcho(healthyRoute,
                        Message.from(healthyFrame)));
                    dispatcher.drainReady();
                    assertEcho(healthy, healthyFrame);
                }
            }
        }
    }

    private static void assertDisconnected(ZlinkSubmitException error) {
        assertTrue(error.getResult() == SubmitResult.NOT_CONNECTED
            || error.getResult() == SubmitResult.NOT_FOUND, error::toString);
    }

    @Test
    void stdinStopFailsWhenBackpressuredPeerWithholdsEchoReads() throws Exception {
        try (var runner = new StreamProcess(CLIENTS, PRESSURE_BODY_SIZE, SHORT_DRAIN_MS,
                    "--send-hwm", Integer.toString(PRESSURE_SEND_HWM),
                    "--sndbuf", Integer.toString(PRESSURE_BUFFER_SIZE),
                    "--sndtimeo", Integer.toString(TIMEOUT_MS));
             var channel = SocketChannel.open();
             var healthy = new Socket();
             var selector = Selector.open()) {
            Socket peer = channel.socket();
            peer.setReceiveBufferSize(PRESSURE_BUFFER_SIZE);
            peer.setSendBufferSize(PRESSURE_BUFFER_SIZE);
            connect(peer, runner.endpoint);
            connect(healthy, runner.endpoint);
            runner.command("START," + PRESSURE_BODY_SIZE);
            runner.until("SERVER_START_READY," + PRESSURE_BODY_SIZE)
                .get(TIMEOUT_MS, TimeUnit.MILLISECONDS);

            byte[] probe = frame(new byte[0], new byte[] {1});
            healthy.getOutputStream().write(probe);
            assertEcho(healthy, probe);

            byte[] packet = frame(new byte[0], new byte[PRESSURE_BODY_SIZE]);
            // Deliberately exceed the benchmark client's one outstanding echo.
            // The small TCP buffers and send HWM force native admission pressure.
            ByteBuffer burst = ByteBuffer.allocate(packet.length * PRESSURE_RECORDS);
            for (int record = 0; record < PRESSURE_RECORDS; record++) {
                burst.put(packet);
            }
            var written = CompletableFuture.runAsync(() -> {
                try {
                    peer.getOutputStream().write(burst.array());
                } catch (IOException failure) {
                    throw new CompletionException(failure);
                }
            });
            written.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            channel.configureBlocking(false);
            channel.register(selector, SelectionKey.OP_READ);
            assertTrue(selector.select(TIMEOUT_MS) > 0, "server produced no echo output");
            // Wait until the unread echoes also block progress on the other
            // route, since the first readable echo can precede backpressure.
            awaitEchoStall(healthy, probe);
            long stopped = System.nanoTime();
            runner.requestStop();
            int exit = runner.exitCode();
            var output = runner.output.lines().toList();
            assertEquals(1, exit, output::toString);
            assertEquals(1, output.stream().filter(
                "multi_server_error:stream_echo:stream_stop_undelivered"::equals).count(),
                output::toString);
            assertTrue(System.nanoTime() - stopped >= TimeUnit.MILLISECONDS.toNanos(SHORT_DRAIN_MS),
                "server failed before the drain timeout");
        }
    }

    private static void awaitEchoStall(Socket healthy, byte[] probe) throws IOException {
        long deadline = System.nanoTime()
            + TimeUnit.MILLISECONDS.toNanos(SERVER_SHUTDOWN_TIMEOUT_MS);
        healthy.setSoTimeout(NO_DATA_MS);
        while (System.nanoTime() < deadline) {
            healthy.getOutputStream().write(probe);
            try {
                assertEcho(healthy, probe);
            } catch (SocketTimeoutException stalled) {
                return;
            }
        }
        throw new AssertionError("the unread echoes never blocked the other route");
    }

    @Test
    void targetGatePrecedesEchoAndFragmentedFramesKeepTheirBoundaries() throws Exception {
        try (var runner = new StreamProcess(CLIENTS);
             var first = new Socket();
             var second = new Socket()) {
            connect(first, runner.endpoint);
            byte[] beforeStart = frame(new byte[] {3, 1, 4}, new byte[] {8, 9});
            var output = first.getOutputStream();
            output.write(beforeStart, 0, 3);
            output.write(beforeStart, 3, beforeStart.length - 3);
            assertNoEcho(first);

            runner.command("START,64");
            var ack = runner.until("SERVER_START_READY,64");
            assertThrows(TimeoutException.class, () -> ack.get(NO_DATA_MS, TimeUnit.MILLISECONDS));
            assertNoEcho(first);
            connect(second, runner.endpoint);
            assertEquals("SERVER_START_READY,64", ack.get(TIMEOUT_MS, TimeUnit.MILLISECONDS));
            assertEcho(first, beforeStart);

            byte[] next = frame(new byte[] {5}, new byte[] {6, 7, 8, 9});
            output.write(next, 0, next.length - 1);
            assertNoEcho(first);
            output.write(next[next.length - 1]);
            assertEcho(first, next);

            byte[] other = frame(new byte[0], new byte[] {42});
            second.getOutputStream().write(other);
            assertEcho(second, other);
            runner.stop();
        }
    }

    @Test
    void stdinStopExitsBeforeStartAndAfterReadyWithoutWaitingForPeerClose() throws Exception {
        try (var runner = new StreamProcess(1)) {
            runner.stop();
        }
        try (var runner = new StreamProcess(1); var peer = new Socket()) {
            connect(peer, runner.endpoint);
            runner.command("START,64");
            runner.until("SERVER_START_READY,64").get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            runner.stop();
        }
    }

    @Test
    void wireStopTokenEndsServer() throws Exception {
        try (var runner = new StreamProcess(1); var peer = new Socket()) {
            connect(peer, runner.endpoint);
            runner.command("START,64");
            runner.until("SERVER_START_READY,64").get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            peer.getOutputStream().write(frame(new byte[0], PerfStopToken.BYTES));
            runner.awaitExit();
        }
    }

    private static void verifySequence(Socket peer, int recordCount, int bodySize) {
        try {
            var input = new DataInputStream(peer.getInputStream());
            for (int sequence = 0; sequence < recordCount; sequence++) {
                byte[] expected = ByteBuffer.allocate(bodySize).putInt(sequence).array();
                assertArrayEquals(frame(new byte[0], expected), input.readNBytes(6 + bodySize));
            }
            assertNoEcho(peer);
        } catch (IOException error) {
            throw new AssertionError(error);
        }
    }

    private static byte[] frame(byte[] header, byte[] body) {
        return ByteBuffer.allocate(6 + header.length + body.length)
            .putShort((short) header.length).putInt(body.length).put(header).put(body).array();
    }

    private static void connect(Socket peer, String endpoint) throws IOException {
        URI address = URI.create(endpoint);
        peer.connect(new InetSocketAddress(address.getHost(), address.getPort()), TIMEOUT_MS);
        peer.setSoTimeout(TIMEOUT_MS);
    }

    private static void assertEcho(Socket peer, byte[] expected) throws IOException {
        assertArrayEquals(expected, peer.getInputStream().readNBytes(expected.length));
    }

    private static void assertNoEcho(Socket peer) throws IOException {
        peer.setSoTimeout(NO_DATA_MS);
        try {
            assertThrows(SocketTimeoutException.class, () -> peer.getInputStream().read());
        } finally {
            peer.setSoTimeout(TIMEOUT_MS);
        }
    }

    private static final class StreamProcess implements AutoCloseable {
        private final Process process;
        private final BufferedReader output;
        private final String endpoint;

        StreamProcess(int clients) throws Exception {
            this(clients, 64, null);
        }

        StreamProcess(int clients, int size, Integer drainOverrideMs, String... pressureOptions) throws Exception {
            try (var port = new ServerSocket(0)) {
                endpoint = "tcp://127.0.0.1:" + port.getLocalPort();
            }
            var command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
                PerfMain.class.getName(), "--multi-server", "STREAM", "tcp", Integer.toString(size),
                "--endpoint", endpoint, "--clients", Integer.toString(clients)));
            command.addAll(List.of(pressureOptions));
            var builder = new ProcessBuilder(command).redirectErrorStream(true);
            if (pressureOptions.length > 0) {
                builder.environment().put("PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES", "1");
                builder.environment().put("PERF_CTX_AUTO_HWM_ENABLE", "0");
            }
            if (drainOverrideMs != null) {
                builder.environment().put("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS",
                    drainOverrideMs.toString());
            }
            process = builder.start();
            output = process.inputReader(StandardCharsets.UTF_8);
            try {
                until("READY," + endpoint).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        CompletableFuture<String> until(String expected) {
            return CompletableFuture.supplyAsync(() -> {
                StringBuilder transcript = new StringBuilder();
                try {
                    String line;
                    while ((line = output.readLine()) != null) {
                        if (line.equals(expected)) {
                            return line;
                        }
                        transcript.append(line).append('\n');
                    }
                } catch (IOException error) {
                    throw new AssertionError(error);
                }
                throw new AssertionError("Missing " + expected + " in " + transcript);
            });
        }

        void command(String text) throws IOException {
            var input = process.getOutputStream();
            input.write((text + "\n").getBytes(StandardCharsets.UTF_8));
            input.flush();
        }

        void requestStop() throws IOException {
            command("STOP");
            process.getOutputStream().close();
        }

        void stop() throws Exception {
            requestStop();
            awaitExit();
        }

        void awaitExit() throws Exception {
            assertEquals(0, exitCode(), () -> output.lines().toList().toString());
        }

        int exitCode() throws InterruptedException {
            assertTrue(process.waitFor(SERVER_SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS),
                "server did not exit within " + SERVER_SHUTDOWN_TIMEOUT_MS + " ms");
            return process.exitValue();
        }

        @Override
        public void close() {
            process.destroyForcibly();
        }
    }
}
