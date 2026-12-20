/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import systems.zlink.perf.PerfControl;
import systems.zlink.perf.PerfUtil;

final class PerfMultiPacing {
    static final int MAX_WAIT_MS = 50;
    static final int MAX_BURST_PER_SENDER = 64;
    static final long NS_PER_MS = 1_000_000L;
    static final long SETTLE_NS = 500_000_000L;
    static final long NS_PER_SECOND = 1_000_000_000L;
    static final long PHASE_DRAIN_LIMIT_NS = readPhaseDrainLimitNs();
    private static final double TARGET_RATE_FRACTION = 0.8d;

    private PerfMultiPacing() {}

    private static long readPhaseDrainLimitNs() {
        try (var resource = PerfMultiPacing.class.getResourceAsStream("/phase_drain_limit_ms.txt")) {
            if (resource == null) {
                throw new IllegalStateException("missing phase drain limit resource");
            }
            return TimeUnit.MILLISECONDS.toNanos(Long.parseLong(
                new String(resource.readAllBytes(), StandardCharsets.US_ASCII).strip()));
        } catch (IOException error) {
            throw new UncheckedIOException("cannot read phase drain limit", error);
        }
    }

    static long latencyDurationNs(PerfUtil.Config config) {
        int seconds =
                PerfUtil.intEnv("PERF_MULTI_LATENCY_DURATION_SECONDS", config.durationSeconds());
        if (seconds <= 0) {
            throw new IllegalArgumentException(config.pattern().toLowerCase(Locale.ROOT) + "_invalid_latency_duration");
        }
        return seconds * NS_PER_SECOND;
    }

    static boolean hasSendTimestamp(PerfUtil.Header header, long receivedAt) {
        return header.sentTsNanos() > 0 && header.sentTsNanos() <= receivedAt;
    }

    static boolean recordLatencySample(PerfUtil.Metrics metrics, PerfUtil.Header header,
                                       long receivedAt) {
        if (header.phase() != PerfUtil.PHASE_LATENCY || !hasSendTimestamp(header, receivedAt)) {
            return false;
        }
        metrics.recordLatencySampleNanos(header.latencyNanos());
        return true;
    }

    static double targetRate(long activeReceived, int activeSeconds) {
        return activeReceived / (double) activeSeconds * TARGET_RATE_FRACTION;
    }

    record Schedule(long epoch, double rate) {
        long dueAt(long submitted) {
            return epoch + (long) (submitted * (double) NS_PER_SECOND / rate);
        }
    }

    // A phase or drain wait blocks for at least 1 ms. Only a paced tick
    // uses zero for a positive sub-millisecond remainder.
    static int pollWaitMillis(long deadline, int limit) {
        long remaining = deadline - System.nanoTime();
        return remaining <= 0 ? 0 : (int) Math.min(limit, Math.max(1L, remaining / NS_PER_MS));
    }

    static int waitMillis(long now, long deadline) {
        return (int) Math.min(MAX_WAIT_MS, Math.max(0, (deadline - now) / NS_PER_MS));
    }

    static boolean isLate(long admittedAt, long due) {
        return admittedAt - due > NS_PER_MS;
    }

    static void printDiagnostics(PerfUtil.Config config, long activeAccepted, double targetRate,
                                 long pacedAccepted, long late, long activeReceived,
                                 long pacedReceived, int latencySeconds) {
        double activeSeconds = config.durationSeconds();
        double pacedReceivedRate = latencySeconds > 0
            ? pacedReceived / (double) latencySeconds : 0.0;
        System.out.printf(Locale.ROOT,
            "BENCH_DIAG,%s,%d,active_sender_rate,%.12g,target_sender_rate,%.12g"
                + ",latency_sends,%d,late_sends_gt_1ms,%d,received_rate,%.12g"
                + ",paced_received_rate,%.12g%n",
            config.pattern(), config.size(), activeAccepted / activeSeconds,
            targetRate, pacedAccepted, late, activeReceived / activeSeconds, pacedReceivedRate);
    }

    record Signal(String pattern, String name, long value, long atNs) {
        void require(String expected) {
            if (!expected.equals(name)) {
                throw new IllegalStateException(
                        pattern + "_expected_" + expected + "_received_" + name);
            }
        }
    }

    static final class PhaseControl {
        private final BlockingQueue<Signal> signals = new LinkedBlockingQueue<>();
        private final String pattern;

        PhaseControl(String pattern, int size) {
            this.pattern = pattern;
            PerfControl.watchInput(
                    pattern,
                    line -> {
                        String[] fields = line.split(",", -1);
                        String name = fields[0];
                        if ("STOP".equals(name) || "QUIT".equals(name)) {
                            stop();
                        } else if (fields.length >= 2 && Integer.toString(size).equals(fields[1])) {
                            long value = fields.length == 3 ? Long.parseLong(fields[2]) : 0;
                            signals.add(new Signal(pattern, name, value, PerfUtil.nowNs()));
                        }
                    },
                    this::stop);
        }

        private void stop() {
            signals.add(new Signal(pattern, "STOP", 0, PerfUtil.nowNs()));
        }

        Signal poll() {
            return signals.poll();
        }

        Signal await(String expected, long timeoutNs) {
            try {
                Signal signal = signals.poll(timeoutNs, TimeUnit.NANOSECONDS);
                if (signal == null) {
                    throw new IllegalStateException(pattern + "_timeout_" + expected);
                }
                signal.require(expected);
                return signal;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(pattern + "_control_interrupted", ex);
            }
        }

        void pause(long waitMs) {
            try {
                Thread.sleep(waitMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(pattern + "_pacing_interrupted", ex);
            }
        }
    }
}
