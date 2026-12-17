/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;

import systems.zlink.contracts.messaging.Message;
import java.util.Arrays;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

final class PerfMeasurement {
    private static final int RUN_ID = 1;
    private static final AtomicLong SEQ = new AtomicLong();
    private static final byte PAYLOAD_PADDING = (byte) 'a';

    private PerfMeasurement() {
    }

    static int runId() {
        return RUN_ID;
    }

    static byte[] preparePayloadBuffer(int size) {
        byte[] buffer = new byte[Math.max(size, PerfMetricHeader.HEADER_SIZE)];
        Arrays.fill(buffer, PAYLOAD_PADDING);
        return buffer;
    }

    static Message payload(byte[] buffer, int size, byte phase, long sequence,
                           long sentNanoTime) {
        PerfMetricHeader.write(buffer, size, phase, sequence, sentNanoTime);
        return Message.from(buffer);
    }

    static Message payloadTemplateForReuse(int size) {
        Message template = new Message(Math.max(size, PerfMetricHeader.HEADER_SIZE));
        for (int index = 0; index < template.size(); index++) {
            template.writeByte(index, PAYLOAD_PADDING);
        }
        return template;
    }

    static void writePayload(Message payload, int size, byte phase, long sentNanoTime) {
        writePayload(payload, size, phase, nextSequence(), sentNanoTime);
    }

    static void writePayload(Message payload, int size, byte phase, long sequence,
                             long sentNanoTime) {
        PerfMetricHeader.write(payload, size, phase, sequence, sentNanoTime);
    }

    static long nextSequence() {
        return SEQ.getAndIncrement();
    }

    static Message resetAndWritePayload(Message previous, byte[] buffer,
                                        int size, byte phase, long sequence,
                                        long sentNanoTime) {
        if (previous != null) {
            previous.close();
        }
        return payload(buffer, size, phase, sequence, sentNanoTime);
    }

    static String endpoint(String transport, String token) {
        return switch (transport) {
            case "tcp", "tls", "ws", "wss" -> transport + "://127.0.0.1:0";
            case "inproc" -> "inproc://perf-" + token + "-" + UUID.randomUUID();
            case "ipc" -> "ipc://" + ipcFile(token).toAbsolutePath();
            default -> throw new IllegalArgumentException("unsupported transport: " + transport);
        };
    }

    static boolean isEchoPattern(String suite, String pattern) {
        return "multi".equals(suite)
            && ("DEALER_ROUTER".equals(pattern)
            || "DEALER_ROUTER_SENDSEND".equals(pattern)
            || "DEALER_ROUTER_REQREP".equals(pattern)
            || "ROUTER_ROUTER".equals(pattern)
            || "ROUTER_ROUTER_SENDSEND".equals(pattern)
            || "ROUTER_ROUTER_REQREP".equals(pattern)
            || "STREAM".equals(pattern));
    }

    // PERF_POLICY.md 1.1: elapsed time, active deadlines, timeouts, drain
    // limits and the metric header `sent_ts_ns` all read one monotonic clock.
    // `System.nanoTime()` is the JDK monotonic time source; HotSpot on Linux
    // implements it with `clock_gettime(CLOCK_MONOTONIC)`, whose epoch is boot
    // time and is therefore shared by every perf process on the host, so a
    // client stamp stays comparable against a server clock. This mirrors the C
    // reference (bindings/c/perf/multi/common/perf_multi_metric_header.hpp
    // now_ns, std::chrono::steady_clock).
    static long nowNs() {
        return System.nanoTime();
    }

    static double bytesToMb(long bytes) {
        return bytes / 1_000_000.0d;
    }

    private static Path ipcFile(String token) {
        Path dir = Path.of(System.getProperty("java.io.tmpdir"), "zlink-java-perf-ipc");
        try {
            Files.createDirectories(dir);
        } catch (java.io.IOException ex) {
            throw new IllegalStateException("failed to create ipc dir", ex);
        }
        String safeToken = token.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "");
        if (safeToken.length() > 8) {
            safeToken = safeToken.substring(0, 8);
        }
        String id = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        return dir.resolve("zj-" + safeToken + "-" + id + ".sock");
    }
}
