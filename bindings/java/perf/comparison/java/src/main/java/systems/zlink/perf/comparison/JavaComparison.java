package systems.zlink.perf.comparison;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.StreamPacket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.StreamRecvMode;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.perf.PerfSocketPollSet;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** One STREAM comparison cell. Each logical stream has at most one outstanding operation. */
public final class JavaComparison {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int READY_TIMEOUT_MS = 10000; // PerfArgs multi default.
    // bindings/cpp/perf/multi/common/perf_stream_frame.hpp:14 (stream_poll_interval).
    private static final int STREAM_POLL_INTERVAL_MS = 10;

    private JavaComparison() {}

    private record EchoRequest(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            int clientId,
            String sequence,
            String correlationId,
            String sentTicks,
            String clockDomainId,
            String returnSpotId,
            String returnChannel,
            String payload) {}

    private record EchoReply(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            int clientId,
            String sequence,
            String correlationId,
            String receivedTicks,
            String clockDomainId,
            String payload) {}

    public static void main(String[] args) throws Exception {
        if (args.length != 6) {
            throw new IllegalArgumentException(
                    "mode payload-size concurrency warmup-seconds duration-seconds drain-timeout-ms");
        }
        String mode = args[0];
        if (!mode.equals("send") && !mode.equals("request"))
            throw new IllegalArgumentException("mode");
        int size = Integer.parseInt(args[1]);
        int concurrency = Integer.parseInt(args[2]);
        int warmup = Integer.parseInt(args[3]);
        int duration = Integer.parseInt(args[4]);
        if (size <= 0 || concurrency <= 0 || warmup < 0 || duration <= 0) {
            throw new IllegalArgumentException("invalid workload");
        }
        String payload = payload(size);
        int drainTimeoutMs = Integer.parseInt(args[5]);
        if (drainTimeoutMs <= 0) throw new IllegalArgumentException("drain timeout");
        String runId = "binding-comparison";
        long[] sequence = new long[concurrency];
        @SuppressWarnings("unchecked")
        CompletableFuture<Void>[] admission = new CompletableFuture[concurrency];
        boolean[] awaitingReply = new boolean[concurrency];
        EchoRequest[] requests = new EchoRequest[concurrency];
        long[] startedAt = new long[concurrency];
        long completed = 0;
        long submitted = 0;
        int startedStreams = 0;
        InflightWindow inflight;
        long measurementStart;
        long measurementEnd;
        long sendHwmBytes;
        try (var context = Zlink.createContext();
                var socket = context.createStreamSocket();
                var packet = new StreamPacket()) {
            socket.options().recvMode(StreamRecvMode.PACKET);
            socket.options().tcpNoDelay(true);
            context.recalculateAutoHwm();
            socket.bind("tcp://127.0.0.1:0");
            System.out.println(socket.options().lastEndpoint());
            System.out.flush();
            long readyDeadline =
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(READY_TIMEOUT_MS);
            RoutingId route;
            try (var readyPoller =
                    PerfSocketPollSet.fromSockets(
                            List.of(socket),
                            PollEventFlags.POLLIN,
                            PollEventFlags.POLLCOMPLETION)) {
                while (true) {
                    if (receive(socket, packet)) {
                        if (!"READY"
                                .equals(
                                        new String(
                                                packet.body().toByteArray(),
                                                StandardCharsets.US_ASCII))) {
                            throw new IllegalStateException("invalid peer readiness");
                        }
                        route = packet.routingId().orElseThrow();
                        packet.close();
                        break;
                    }
                    if (System.nanoTime() >= readyDeadline)
                        throw new IllegalStateException("peer readiness timeout");
                    readyPoller.poll(STREAM_POLL_INTERVAL_MS);
                }
            }
            context.recalculateAutoHwm();
            sendHwmBytes = socket.options().sendHwm();
            try (var poller =
                    PerfSocketPollSet.fromSockets(
                            List.of(socket),
                            PollEventFlags.POLLIN,
                            PollEventFlags.POLLCOMPLETION)) {
                measurementStart = System.nanoTime() + TimeUnit.SECONDS.toNanos(warmup);
                measurementEnd = measurementStart + TimeUnit.SECONDS.toNanos(duration);
                inflight = new InflightWindow(measurementStart, measurementEnd);
                long drainEnd = measurementEnd + TimeUnit.MILLISECONDS.toNanos(drainTimeoutMs);
                while (true) {
                    long now = System.nanoTime();
                    boolean worked = false;
                    for (int stream = 0; stream < concurrency; stream++) {
                        if (admission[stream] != null && admission[stream].isDone()) {
                            admission[stream].join();
                            admission[stream] = null;
                            if (mode.equals("send")) {
                                long terminal = System.nanoTime();
                                inflight.change(-1, terminal);
                                if (startedAt[stream] >= measurementStart && terminal < measurementEnd) completed++;
                            }
                            worked = true;
                        }
                        if (now >= measurementEnd
                                || admission[stream] != null
                                || awaitingReply[stream]) continue;
                        long started = System.nanoTime();
                        if (started >= measurementEnd) continue;
                        if (sequence[stream] == 0) startedStreams++;
                        EchoRequest request =
                                new EchoRequest(
                                        runId,
                                        mode + "-" + size,
                                        started < measurementStart ? "0" : "1",
                                        started < measurementStart ? "warmup" : "measured",
                                        stream,
                                        Long.toString(++sequence[stream]),
                                        mode
                                                + "-"
                                                + size
                                                + "/"
                                                + (started < measurementStart
                                                        ? "warmup"
                                                        : "measured")
                                                + "/"
                                                + stream
                                                + "/"
                                                + sequence[stream],
                                        Long.toString(started),
                                        "binding-java",
                                        null,
                                        null,
                                        payload);
                        byte[] body = JSON.writeValueAsBytes(request);
                        byte[] frame =
                                ByteBuffer.allocate(6 + body.length)
                                        .putShort((short) 0)
                                        .putInt(body.length)
                                        .put(body)
                                        .array();
                        inflight.change(1, System.nanoTime());
                        admission[stream] =
                                socket.send(route)
                                        .message(Message.from(frame))
                                        .submit()
                                        .admitted()
                                        .toCompletableFuture();
                        submitted++;
                        if (mode.equals("request")) awaitingReply[stream] = true;
                        requests[stream] = request;
                        startedAt[stream] = started;
                        worked = true;
                    }
                    if (mode.equals("request")) {
                        while (receive(socket, packet)) {
                            EchoReply reply =
                                    JSON.readValue(packet.body().toByteArray(), EchoReply.class);
                            int stream = reply.clientId();
                            if (stream < 0 || stream >= concurrency || !awaitingReply[stream]) {
                                throw new IllegalStateException("unexpected reply stream");
                            }
                            EchoRequest expected = requests[stream];
                            if (!expected.runId().equals(reply.runId())
                                    || !expected.cellId().equals(reply.cellId())
                                    || !expected.resetSeq().equals(reply.resetSeq())
                                    || !expected.phase().equals(reply.phase())
                                    || expected.clientId() != reply.clientId()
                                    || !expected.sequence().equals(reply.sequence())
                                    || !expected.correlationId().equals(reply.correlationId())
                                    || !expected.payload().equals(reply.payload())
                                    || reply.clockDomainId() == null
                                    || reply.clockDomainId().isEmpty()) {
                                throw new IllegalStateException("typed echo mismatch");
                            }
                            Long.parseLong(reply.receivedTicks());
                            awaitingReply[stream] = false;
                            long terminal = System.nanoTime();
                            inflight.change(-1, terminal);
                            if (startedAt[stream] >= measurementStart && terminal < measurementEnd) completed++;
                            packet.close();
                            worked = true;
                        }
                    }
                    if (now >= measurementEnd) {
                        boolean pending = false;
                        for (int stream = 0; stream < concurrency; stream++) {
                            pending |= admission[stream] != null || awaitingReply[stream];
                        }
                        if (!pending) break;
                        if (now >= drainEnd)
                            throw new IllegalStateException("comparison drain timeout");
                    }
                    if (!worked) poller.poll(STREAM_POLL_INTERVAL_MS);
                }
            }
        }
        if (completed == 0) throw new IllegalStateException("no completed operations");
        if (startedStreams != concurrency)
            throw new IllegalStateException("requested and started stream counts differ");
        ObjectNode artifact = JSON.createObjectNode();
        artifact.put("mode", mode);
        artifact.put("payloadSize", size);
        artifact.put("concurrency", concurrency);
        artifact.put("peakInFlight", startedStreams);
        artifact.set("metrics", JSON.valueToTree(inflight.metrics()));
        artifact.put("sendHwmBytes", sendHwmBytes);
        artifact.put("warmupSeconds", warmup);
        artifact.put("durationSeconds", duration);
        artifact.put("completionBoundary", mode.equals("send") ? "send-admission" : "typed-echo");
        artifact.put("completed", completed);
        artifact.put("submitted", submitted);
        artifact.put("errors", 0);
        artifact.put("drainTimeoutMs", drainTimeoutMs);
        artifact.put("loadedCoreFile", loadedCoreFile());
        System.out.println(JSON.writeValueAsString(artifact));
    }

    private static String loadedCoreFile() throws Exception {
        try (var lines = Files.lines(Path.of("/proc/self/maps"))) {
            return lines.map(line -> line.substring(line.lastIndexOf(' ') + 1))
                    .filter(
                            path ->
                                    Path.of(path)
                                            .getFileName()
                                            .toString()
                                            .startsWith("libzlink.so"))
                    .distinct()
                    .reduce(
                            (left, right) -> {
                                throw new IllegalStateException("multiple loaded Core libraries");
                            })
                    .orElseThrow(() -> new IllegalStateException("loaded Core library not found"));
        }
    }

    private static String payload(int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) bytes[i] = (byte) ((31 * i + 17 * (i / 251) + 29) & 255);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static boolean receive(StreamSocket socket, StreamPacket packet) {
        try {
            return socket.recvPacket(packet, RecvFlags.DONT_WAIT);
        } catch (ZlinkRecvException error) {
            if (error.getResult() == RecvResult.NO_DATA || error.getResult() == RecvResult.BUSY) {
                return false;
            }
            throw error;
        }
    }
}
