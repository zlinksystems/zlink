/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PerfMultiStreamTest {
    private static final int TIMEOUT_MS = 10_000;
    private static final int NO_DATA_MS = 200;
    private static final int CLIENTS = 2;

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
            server.options().sendHwm(8192);
            server.options().sendBuffer(4096);
            server.bind("tcp://127.0.0.1:0");
            peer.setReceiveBufferSize(4096);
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
                int recordCount = 64;
                int bodySize = 16384;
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
            try (var port = new ServerSocket(0)) {
                endpoint = "tcp://127.0.0.1:" + port.getLocalPort();
            }
            process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
                PerfMain.class.getName(), "--multi-server", "STREAM", "tcp", "64",
                "--endpoint", endpoint, "--clients", Integer.toString(clients))
                .redirectErrorStream(true).start();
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

        void stop() throws Exception {
            command("STOP");
            awaitExit();
        }

        void awaitExit() throws Exception {
            assertTrue(process.waitFor(TIMEOUT_MS, TimeUnit.MILLISECONDS), "server did not stop");
            assertEquals(0, process.exitValue(), () -> output.lines().toList().toString());
        }

        @Override
        public void close() {
            process.destroyForcibly();
        }
    }
}
