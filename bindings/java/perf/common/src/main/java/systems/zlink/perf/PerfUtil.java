/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.sockets.PairSocket;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.sockets.SubSocket;
import systems.zlink.contracts.messaging.TopicMessage;
import java.time.Duration;
import java.util.Optional;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

public final class PerfUtil {
    public static final int PHASE_UNKNOWN = -1;
    public static final int PHASE_WARMUP = 0;
    public static final int PHASE_ACTIVE = 1;
    public static final int PHASE_COOLDOWN = 2;
    public static final int PHASE_LATENCY = 3;
    public static final int HEADER_SIZE = PerfMetricHeader.HEADER_SIZE;
    private static final int MEASUREMENT_PART_COUNT =
        "1".equals(System.getenv("PERF_PART_COUNT")) ? 1 : 2;

    public static int measurementPartCount() {
        return MEASUREMENT_PART_COUNT;
    }

    public static Message measurementTail() {
        return new Message(0);
    }

    public static boolean measurementPartsValid(List<Message> parts) {
        return parts != null
            && parts.size() == measurementPartCount()
            && (measurementPartCount() == 1 || parts.get(1).size() == 0);
    }

    public static Message measurementPayload(List<Message> parts) {
        return measurementPartsValid(parts) ? parts.get(0) : null;
    }

    private PerfUtil() {
    }

    public record Config(
        String suite,
        String pattern,
        String transport,
        int size,
        int durationSeconds,
        String endpoint,
        int clients,
        int ioThreads,
        long sendHwm,
        long recvHwm,
        int sendBuffer,
        int recvBuffer,
        int sendTimeoutMs,
        int recvTimeoutMs,
        long monitorHwm,
        int connectReadyTimeoutMs,
        int connectConcurrency,
        int batchSize
    ) {
    }

    public record Header(byte phase, long latencyNanos, long sentTsNanos) {
    }

    public static final class Result {
        final String status;
        final String reason;
        final String pattern;
        final String transport;
        final int size;
        final double throughput;
        final double bandwidth;
        final double latencyMean;
        final double latencyP95;
        final double latencyP99;

        public Result(String status, String reason, String pattern, String transport,
                      int size, double throughput, double bandwidth,
                      double latencyMean, double latencyP95, double latencyP99) {
            this.status = status;
            this.reason = reason;
            this.pattern = pattern;
            this.transport = transport;
            this.size = size;
            this.throughput = throughput;
            this.bandwidth = bandwidth;
            this.latencyMean = latencyMean;
            this.latencyP95 = latencyP95;
            this.latencyP99 = latencyP99;
        }

        public static Result unsupported(String reason, Config config) {
            return new Result("unsupported", reason, config.pattern(),
                config.transport(), config.size(), 0.0d, 0.0d, 0.0d, 0.0d,
                0.0d);
        }

        public static Result silent(Config config) {
            return new Result("silent", "-", config.pattern(), config.transport(),
                config.size(), 0.0d, 0.0d, 0.0d, 0.0d, 0.0d);
        }

        public String status() {
            return status;
        }

        public Result withInvalidLatency(String reason) {
            return new Result(status, reason, pattern, transport, size, throughput,
                bandwidth, Double.NaN, Double.NaN, Double.NaN);
        }

        public String toLine(String libTag) {
            return PerfReport.format(this, libTag);
        }
    }

    public static final class Metrics {
        private final PerfMetricsCollector delegate;

        public Metrics(Config config) {
            delegate = new PerfMetricsCollector(config.suite());
        }

        public void recordNanos(long value) {
            delegate.recordNanos(value);
        }

        public void recordEvent() {
            delegate.recordEvent();
        }

        public void recordLatencySampleNanos(long value) {
            delegate.recordLatencySampleNanos(value);
        }

        public long eventCount() {
            return delegate.eventCount();
        }

        public long latencySampleCount() {
            return delegate.latencySampleCount();
        }

        public double[] latencyPercentilesNanos(double... percentiles) {
            return delegate.latencyPercentilesNanos(percentiles);
        }

        public Result finishSingle(Config config) {
            return delegate.finishSingle(config);
        }

        public Result finishMulti(Config config) {
            return delegate.finishMulti(config);
        }
    }

    public static Config parseSingleArgs(String[] args) {
        return PerfArgs.parseSingleArgs(args);
    }

    public static Config parseMultiArgs(String[] args) {
        return PerfArgs.parseMultiArgs(args);
    }

    public static int runId() {
        return PerfMeasurement.runId();
    }

    public static byte[] preparePayloadBuffer(int size) {
        return PerfMeasurement.preparePayloadBuffer(size);
    }

    public static Message payload(byte[] buffer, int size, byte phase,
                                  long sequence, long sentNanoTime) {
        return PerfMeasurement.payload(buffer, size, phase, sequence,
            sentNanoTime);
    }

    public static Message payloadTemplate(int size) {
        return PerfMeasurement.payloadTemplateForReuse(size);
    }

    public static long nextSequence() {
        return PerfMeasurement.nextSequence();
    }

    public static Message resetAndWritePayload(Message previous,
                                               byte[] buffer, int size,
                                               byte phase, long sequence,
                                               long sentNanoTime) {
        return PerfMeasurement.resetAndWritePayload(previous, buffer, size,
            phase, sequence, sentNanoTime);
    }

    public static void writePayload(Message payload, int size, byte phase,
                                    long sentNanoTime) {
        PerfMeasurement.writePayload(payload, size, phase, sentNanoTime);
    }

    public static Header decodeHeader(Message message, int expectedSize) {
        return PerfMetricHeader.decode(message, expectedSize);
    }

    public static Header decodeHeader(Message message, int expectedSize,
                                      long receivedNanoTime) {
        return PerfMetricHeader.decode(message, expectedSize,
            receivedNanoTime);
    }

    public static boolean recordActiveLatency(Metrics metrics, Message message,
                                              int expectedSize,
                                              boolean halfRoundTrip) {
        return PerfMetricHeader.recordActiveLatency(metrics, message,
            expectedSize, halfRoundTrip);
    }

    public static boolean recordActiveLatency(Metrics metrics, Message message,
                                              int expectedSize,
                                              boolean halfRoundTrip,
                                              long receivedNanoTime) {
        return PerfMetricHeader.recordActiveLatency(metrics, message,
            expectedSize, halfRoundTrip, receivedNanoTime);
    }

    public static boolean isPubSubMarker(Message message, int size, int phase) {
        return PerfMetricHeader.isPubSubMarker(message, size, phase);
    }

    public static int headerPhase(Message message, int expectedSize) {
        return PerfMetricHeader.phase(message, expectedSize);
    }

    public static int recordOneWayLatency(Metrics metrics, Message message,
                                          int expectedSize, long activeEnd) {
        return PerfMetricHeader.recordOneWayLatency(metrics, message,
            expectedSize, activeEnd);
    }

    public static String endpoint(String transport, String token) {
        return PerfMeasurement.endpoint(transport, token);
    }

    public static String bindEndpoint(String endpoint, String transport) {
        return switch (transport) {
            case "tcp", "tls", "ws", "wss" ->
                endpoint.replaceFirst(":[0-9]+$", ":*");
            default -> endpoint;
        };
    }

    public static String connectedEndpoint(Socket boundSocket, String fallback,
                                           String transport) {
        return switch (transport) {
            case "tcp", "tls", "ws", "wss" -> boundSocket.options().lastEndpoint();
            default -> fallback;
        };
    }

    public static Result classifyFailure(Config config, Throwable failure) {
        return PerfPolicy.classifyFailure(config, failure);
    }

    public static void configureServerTls(Socket socket, String transport) {
        PerfTransport.configureServerTls(socket, transport);
    }

    public static void configureClientTls(Socket socket, String transport) {
        PerfTransport.configureClientTls(socket, transport);
    }

    public static Context newContext(Config config) {
        return PerfTransport.newContext(config);
    }

    public static boolean singleManualSocketOverridesEnabled() {
        return PerfArgs.singleManualSocketOverridesEnabled();
    }

    public static void applySocketOptions(Socket socket, Config config) {
        PerfTransport.applySocketOptions(socket, config);
    }

    public static void recalculateAutoHwm(Context ctx) {
        PerfTransport.recalculateAutoHwm(ctx);
    }

    public static void printMultiSocketAutoHwm(Config config, Socket socket,
                                               String component, String label,
                                               SocketType socketType) {
        PerfAutoHwm.printMultiSocket(config, socket, component, label,
            socketType);
    }

    public static void printMultiMonitorAutoHwm(Config config,
                                                SocketMonitor monitor,
                                                String component, String label,
                                                SocketType socketType) {
        PerfAutoHwm.printMultiMonitor(config, monitor, component, label,
            socketType);
    }

    public static <T> T awaitStage(CompletionStage<T> stage) {
        try {
            return stage.toCompletableFuture().join();
        } catch (CompletionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw ex;
        }
    }

    public static void waitForMonitorEvent(SocketMonitor monitor,
                                           systems.zlink.contracts.eventing.MonitorEventType expectedEvent,
                                           int expectedCount, Duration timeout,
                                           String label) {
        PerfTransport.waitForMonitorEvent(monitor, expectedEvent, expectedCount,
            timeout, label);
    }

    public static Runnable beginMonitorEventWait(SocketMonitor monitor,
            systems.zlink.contracts.eventing.MonitorEventType expectedEvent,
            int expectedCount, Duration timeout, String label) {
        var wait = PerfTransport.beginMonitorEventWait(monitor, expectedEvent,
            expectedCount);
        return () -> wait.await(timeout, label);
    }

    public static boolean recvNoWait(
        PairSocket socket,
        systems.zlink.contracts.messaging.Received received) {
        try {
            return socket.recv(received, RecvFlags.DONT_WAIT);
        } catch (ZlinkRecvException ex) {
            return recvExceptionToFalse(ex);
        }
    }

    public static boolean recvNoWait(
        DealerSocket socket,
        systems.zlink.contracts.messaging.Received received) {
        try {
            return socket.recv(received, RecvFlags.DONT_WAIT);
        } catch (ZlinkRecvException ex) {
            return recvExceptionToFalse(ex);
        }
    }

    public static systems.zlink.contracts.messaging.Received recvNoWait(
        DealerSocket socket) {
        systems.zlink.contracts.messaging.Received received =
            new systems.zlink.contracts.messaging.Received();
        return recvNoWait(socket, received) ? received : null;
    }

    public static boolean recvNoWait(
        RouterSocket socket,
        systems.zlink.contracts.messaging.Received received) {
        try {
            return socket.recv(received, RecvFlags.DONT_WAIT);
        } catch (ZlinkRecvException ex) {
            return recvExceptionToFalse(ex);
        }
    }

    private static boolean recvExceptionToFalse(ZlinkRecvException ex) {
        if (ex.getResult() == RecvResult.NO_DATA
            || ex.getResult() == RecvResult.BUSY) {
            return false;
        }
        throw ex;
    }

    public static Optional<TopicMessage> subscribeNoWait(SubSocket socket) {
        TopicMessage message = new TopicMessage();
        return socket.subscribe(message, RecvFlags.DONT_WAIT)
            ? Optional.of(message)
            : Optional.empty();
    }

    public static long nowNs() {
        return PerfMeasurement.nowNs();
    }

    private static <T> Optional<T> tryOptional(CheckedSupplier<T> supplier) {
        try {
            return Optional.ofNullable(supplier.get());
        } catch (ZlinkRecvException ex) {
            if (ex.getResult() == RecvResult.NO_DATA
                || ex.getResult() == RecvResult.BUSY) {
                return Optional.empty();
            }
            throw ex;
        }
    }

    @FunctionalInterface
    private interface CheckedSupplier<T> {
        T get();
    }

    public static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(value);
    }
}
