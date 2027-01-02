// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.LogicalType;
import com.sun.management.OperatingSystemMXBean;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkBindException;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.contracts.errors.ZlinkException;
import systems.zlink.contracts.errors.ZlinkHandlerException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.AutoHwmProfile;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

final class Comparison {
    private static final OperatingSystemMXBean PROCESS =
            ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);

    static final ObjectMapper JSON =
            JsonMapper.builder()
                    .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                    .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .withCoercionConfig(
                            LogicalType.Textual,
                            config ->
                                    config.setCoercion(
                                                    CoercionInputShape.Integer, CoercionAction.Fail)
                                            .setCoercion(
                                                    CoercionInputShape.Float, CoercionAction.Fail)
                                            .setCoercion(
                                                    CoercionInputShape.Boolean,
                                                    CoercionAction.Fail))
                    .build();

    static StreamRequest streamRequest(
            String run, String cell, int stream, String domain, String payload) {
        return new StreamRequest(run, cell, "warmup", stream, domain, payload);
    }

    static void setPhase(StreamRequest dto, String phase) {
        dto.updatePhase(phase);
    }

    static byte[] encodeOperation(
            StreamRequest dto, String cell, String phase, int stream, String serial, long ticks)
            throws IOException {
        dto.updateOperation(phase, serial, ticks);
        return JSON.writeValueAsBytes(dto);
    }

    static void validateReply(
            StreamRequest request, String sequence, String correlationId, EchoReply echo) {
        if (!request.runId.equals(echo.runId())
                || !request.cellId.equals(echo.cellId())
                || !request.resetSeq.equals(echo.resetSeq())
                || !request.phase.equals(echo.phase())
                || request.clientId != echo.clientId()
                || !sequence.equals(echo.sequence())
                || !correlationId.equals(echo.correlationId())
                || !request.payload.equals(echo.payload())
                || !validTicks(echo.receivedTicks())
                || echo.clockDomainId() == null
                || echo.clockDomainId().isEmpty())
            throw new IllegalStateException("invalid reply identity or payload");
    }

    // Source-only mutable DTO reused per logical stream (§11.4); fields match EchoRequest order.
    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    @JsonPropertyOrder({
        "runId",
        "cellId",
        "resetSeq",
        "phase",
        "clientId",
        "sequence",
        "correlationId",
        "sentTicks",
        "clockDomainId",
        "returnSpotId",
        "returnChannel",
        "payload"
    })
    static final class StreamRequest {
        final String runId;
        final String cellId;
        String resetSeq;
        String phase;
        final int clientId;
        String sequence;
        String correlationId;
        String sentTicks;
        final String clockDomainId;
        final String returnSpotId;
        final String returnChannel;
        final String payload;

        StreamRequest(
                String runId,
                String cellId,
                String phase,
                int clientId,
                String domain,
                String payload) {
            this.runId = runId;
            this.cellId = cellId;
            this.clientId = clientId;
            this.clockDomainId = domain;
            this.returnSpotId = null;
            this.returnChannel = null;
            this.payload = payload;
            updatePhase(phase);
            this.sequence = "0";
            this.correlationId = cellId + "/" + phase + "/" + clientId + "/0";
            this.sentTicks = "0";
        }

        void updatePhase(String nextPhase) {
            phase = nextPhase;
            resetSeq = nextPhase.equals("warmup") ? "0" : "1";
        }

        void updateOperation(String opPhase, String serial, long ticks) {
            sequence = serial;
            correlationId = cellId + "/" + opPhase + "/" + clientId + "/" + serial;
            sentTicks = Long.toString(ticks);
        }
    }

    record EchoRequest(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            @JsonProperty(required = true) int clientId,
            String sequence,
            String correlationId,
            String sentTicks,
            String clockDomainId,
            String returnSpotId,
            String returnChannel,
            String payload) {
        static EchoRequest create(
                String runId,
                String cellId,
                String phase,
                int clientId,
                long sequence,
                String ticks,
                String domain,
                String payload) {
            String serial = Long.toUnsignedString(sequence);
            return new EchoRequest(
                    runId,
                    cellId,
                    phase.equals("warmup") ? "0" : "1",
                    phase,
                    clientId,
                    serial,
                    String.join("/", cellId, phase, Integer.toString(clientId), serial),
                    ticks,
                    domain,
                    null,
                    null,
                    payload);
        }

        void validate(
                String expectedRun,
                String expectedCell,
                String expectedPhase,
                int streams,
                String expectedPayload) {
            long serial = Long.parseUnsignedLong(sequence);
            if (clientId < 0
                    || clientId >= streams
                    || serial == 0
                    || !validTicks(sentTicks)
                    || clockDomainId == null
                    || clockDomainId.isEmpty()
                    || !equals(
                            create(
                                    expectedRun,
                                    expectedCell,
                                    expectedPhase,
                                    clientId,
                                    serial,
                                    sentTicks,
                                    clockDomainId,
                                    expectedPayload)))
                throw new IllegalStateException("invalid request identity or payload");
        }

        EchoReply reply(String ticks, String domain) {
            return new EchoReply(
                    runId,
                    cellId,
                    resetSeq,
                    phase,
                    clientId,
                    sequence,
                    correlationId,
                    ticks,
                    domain,
                    payload);
        }
    }

    record EchoReply(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            @JsonProperty(required = true) int clientId,
            String sequence,
            String correlationId,
            String receivedTicks,
            String clockDomainId,
            String payload) {}

    static boolean validTicks(String value) {
        return value.equals(Long.toString(Long.parseLong(value)));
    }

    static Context createContext() {
        var context = Zlink.createContext();
        try {
            context.options().coreHwmProfile(AutoHwmProfile.BALANCED);
            context.recalculateAutoHwm();
            return context;
        } catch (RuntimeException error) {
            context.close();
            throw error;
        }
    }

    static String payload(int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) bytes[i] = (byte) ((31 * i + 17 * (i / 251) + 29) % 256);
        return Base64.getEncoder().encodeToString(bytes);
    }

    static Map<String, Object> runtime() throws Exception {
        Map<String, Object> ready = new LinkedHashMap<>();
        try (var maps = Files.lines(Path.of("/proc/self/maps"))) {
            var paths =
                    maps.map(
                                    line ->
                                            line.substring(
                                                    line.indexOf('/') < 0
                                                            ? line.length()
                                                            : line.indexOf('/')))
                            .filter(path -> path.contains("/libzlink.so"))
                            .distinct()
                            .toList();
            if (paths.size() != 1)
                throw new IllegalStateException("expected one loaded Core library: " + paths);
            ready.put("loadedCoreFile", paths.getFirst());
        }
        ready.put(
                "loadedBindingFile",
                Path.of(Zlink.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                        .toString());
        return ready;
    }

    static void print(Map<String, Object> value) throws IOException {
        System.out.println(JSON.writeValueAsString(value));
        System.out.flush();
    }

    static Map<String, Object> sourceResult(
            String mode,
            int size,
            int streams,
            int warmup,
            int duration,
            int timeout,
            long submitted,
            long completed,
            int peak,
            double seconds,
            long sendHwm,
            long appliedHwm,
            double cpuSeconds,
            Map<String, Object> metrics) {
        return Map.ofEntries(
                Map.entry("mode", mode),
                Map.entry("payloadSize", size),
                Map.entry("concurrency", streams),
                Map.entry("warmupSeconds", warmup),
                Map.entry("durationSeconds", duration),
                Map.entry("drainTimeoutMs", timeout),
                Map.entry("submitted", submitted),
                Map.entry("completed", completed),
                Map.entry("peakInFlight", peak),
                Map.entry("measuredSeconds", seconds),
                Map.entry("sendHwmBytes", sendHwm),
                Map.entry("appliedHwmBytes", appliedHwm),
                Map.entry("sourceCpuSeconds", cpuSeconds),
                Map.entry("errors", 0),
                Map.entry("metrics", metrics),
                Map.entry(
                        "completionBoundary",
                        mode.equals("send") ? "send-admission" : "typed-echo"));
    }

    /**
     * CPU seconds this process uses from now until {@code end} on the {@link System#nanoTime}
     * clock. Like the Framework perf sampler, another thread reads the end value when the scheduled
     * window ends, so the drain after the window is not included.
     */
    static CompletableFuture<Double> cpuSecondsUntil(long end) {
        long begin = PROCESS.getProcessCpuTime();
        return CompletableFuture.supplyAsync(
                () -> (PROCESS.getProcessCpuTime() - begin) / 1e9,
                CompletableFuture.delayedExecutor(end - System.nanoTime(), TimeUnit.NANOSECONDS));
    }

    /**
     * Ends the process and leaves the reason on stderr. The receive thread can be blocked in a
     * receive when a worker fails, so every failure of a serving target ends the process here.
     */
    static void endProcess(Throwable reason) {
        describeZlinkFailure(reason);
        reason.printStackTrace();
        System.exit(1);
    }

    private static void describeZlinkFailure(Throwable reason) {
        for (Throwable current = reason; current != null; current = current.getCause()) {
            if (current instanceof ZlinkException zlink) {
                Object result =
                        switch (zlink) {
                            case ZlinkBindException e -> e.getResult();
                            case ZlinkCloseException e -> e.getResult();
                            case ZlinkConfigException e -> e.getResult();
                            case ZlinkConnectException e -> e.getResult();
                            case ZlinkHandlerException e -> e.getResult();
                            case ZlinkRecvException e -> e.getResult();
                            case ZlinkRequestException e -> e.getResult();
                            case ZlinkSubmitException e -> e.getResult();
                            default -> zlink.getCode();
                        };
                System.err.printf(
                        "%s: result=%s code=%d errno=%d%n",
                        zlink.getClass().getSimpleName(),
                        result,
                        zlink.getCode(),
                        zlink.getNativeErrno());
                return;
            }
        }
    }

    /** Which target thread parses, validates and answers a message. */
    enum Handling {
        RECEIVE_THREAD("receive-thread", 0),
        WORKERS("workers", Runtime.getRuntime().availableProcessors());

        /** The Framework's default Application job queue limit for each CPU. */
        private static final int QUEUE_LIMIT_PER_WORKER = 128;

        final String label;
        final int workers;

        Handling(String label, int workers) {
            this.label = label;
            this.workers = workers;
        }

        /** The most messages that can be received but not completely handled. */
        int queueLimit() {
            return QUEUE_LIMIT_PER_WORKER * workers;
        }

        static Handling of(String label) {
            for (Handling handling : values()) {
                if (handling.label.equals(label)) return handling;
            }
            throw new IllegalArgumentException("unknown target handling: " + label);
        }
    }

    /** Messages completely handled by one thread. */
    static final class Tally {
        // The slot has 64 bytes on both sides, so counts of two threads never share a cache line.
        private static final int SLOT = 7;
        private final long[] cells = new long[16];

        void add() {
            cells[SLOT]++;
        }

        long handled() {
            return cells[SLOT];
        }
    }

    /**
     * Enforces the start, reset and stop barriers. Only the receive thread calls {@link #control}
     * and {@link #settle}, and only while no message is being handled. Worker threads read the
     * phase and the stream count between those calls, so this state needs no lock.
     */
    static final class PeerWindow {
        private final int payloadSize;
        final String runId;
        final Handling handling;
        int streams;
        String phase = "warmup";
        private final List<Tally> tallies = new ArrayList<>();
        private long warmupTotal;
        private long start;
        private long cpuStart;
        private long appliedHwm;
        private long expected;
        private Runnable acknowledge;

        PeerWindow(int payloadSize, String runId, Handling handling) {
            this.payloadSize = payloadSize;
            this.runId = runId;
            this.handling = handling;
        }

        /** Registers the count of one handling thread, before that thread starts. */
        Tally tally() {
            var tally = new Tally();
            tallies.add(tally);
            return tally;
        }

        /** Whether a reset or stop still waits for the operations it names. */
        boolean barrierPending() {
            return acknowledge != null;
        }

        void control(String text, Runnable reply) {
            var words = text.split(" ");
            if (acknowledge != null)
                throw new IllegalStateException("duplicate comparison barrier");
            switch (words[0]) {
                case "!start" -> {
                    if (words.length != 3 || streams != 0 || !runId.equals(words[1]))
                        throw new IllegalStateException("invalid comparison start");
                    streams = Integer.parseInt(words[2]);
                    if (streams <= 0) throw new IllegalStateException("invalid stream count");
                    reply.run();
                }
                case "!reset", "!stop" -> {
                    String command = phase.equals("warmup") ? "!reset" : "!stop";
                    if (words.length != 2 || streams == 0 || !words[0].equals(command))
                        throw new IllegalStateException("unexpected comparison barrier");
                    expected = Long.parseLong(words[1]);
                    acknowledge = reply;
                }
                default -> throw new IllegalStateException("unknown comparison control");
            }
        }

        Map<String, Object> settle(LongSupplier sendHwm, Context context) {
            if (acknowledge == null) return null;
            long total = tallies.stream().mapToLong(Tally::handled).sum();
            if (total > expected)
                throw new IllegalStateException(
                        "target validated more operations than source submitted");
            if (total != expected) return null;
            Map<String, Object> result = null;
            if (phase.equals("warmup")) {
                phase = "measured";
                warmupTotal = total;
                cpuStart = PROCESS.getProcessCpuTime();
                start = System.nanoTime();
                appliedHwm = context.coreHwmBudgetSnapshot().totalAppliedHwmBytes();
            } else {
                double seconds = (System.nanoTime() - start) / 1e9;
                long measured = total - warmupTotal;
                long bytes = measured * payloadSize;
                result = new LinkedHashMap<>();
                result.put("sendHwmBytes", sendHwm.getAsLong());
                result.put("appliedHwmBytes", appliedHwm);
                result.put("peerMeasurementSeconds", seconds);
                result.put(
                        "peerCpuCores", (PROCESS.getProcessCpuTime() - cpuStart) / 1e9 / seconds);
                result.put("peerFramesReceived", measured);
                result.put("peerFramesTotal", total);
                result.put("peerBytesReceived", bytes);
                result.put("peerFramesPerSecond", measured / seconds);
                result.put("peerBytesPerSecond", bytes / seconds);
                result.put("targetHandling", handling.label);
                result.put("targetWorkers", handling.workers);
                result.put(
                        "targetQueueLimit",
                        handling == Handling.WORKERS ? handling.queueLimit() : null);
            }
            acknowledge.run();
            acknowledge = null;
            return result;
        }
    }

    private Comparison() {}
}
