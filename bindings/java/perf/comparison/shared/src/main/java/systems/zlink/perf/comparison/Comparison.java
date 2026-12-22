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
import systems.zlink.contracts.sockets.AutoHwmProfile;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;

final class Comparison {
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
                Map.entry("errors", 0),
                Map.entry("metrics", metrics),
                Map.entry(
                        "completionBoundary",
                        mode.equals("send") ? "send-admission" : "typed-echo"));
    }

    /** Counts validated operations and enforces the reset and stop barriers. */
    static final class PeerWindow {
        private final OperatingSystemMXBean cpu =
                ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
        private final int payloadSize;
        final String runId;
        int streams;
        String phase = "warmup";
        private long total;
        private long measured;
        private long start;
        private long cpuStart;
        private long appliedHwm;
        private long expected;
        private Runnable acknowledge;

        PeerWindow(int payloadSize, String runId) {
            this.payloadSize = payloadSize;
            this.runId = runId;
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

        void validated() {
            total++;
            if (phase.equals("measured")) measured++;
        }

        Map<String, Object> settle(LongSupplier sendHwm, Context context) {
            if (acknowledge == null) return null;
            if (total > expected)
                throw new IllegalStateException(
                        "target validated more operations than source submitted");
            if (total != expected) return null;
            Map<String, Object> result = null;
            if (phase.equals("warmup")) {
                phase = "measured";
                cpuStart = cpu.getProcessCpuTime();
                start = System.nanoTime();
                appliedHwm = context.coreHwmBudgetSnapshot().totalAppliedHwmBytes();
            } else {
                double seconds = (System.nanoTime() - start) / 1e9;
                long bytes = measured * payloadSize;
                result =
                        Map.of(
                                "sendHwmBytes",
                                sendHwm.getAsLong(),
                                "appliedHwmBytes",
                                appliedHwm,
                                "peerMeasurementSeconds",
                                seconds,
                                "peerCpuCores",
                                (cpu.getProcessCpuTime() - cpuStart) / 1e9 / seconds,
                                "peerFramesReceived",
                                measured,
                                "peerFramesTotal",
                                total,
                                "peerBytesReceived",
                                bytes,
                                "peerFramesPerSecond",
                                measured / seconds,
                                "peerBytesPerSecond",
                                bytes / seconds);
            }
            acknowledge.run();
            acknowledge = null;
            return result;
        }
    }

    private Comparison() {}
}
