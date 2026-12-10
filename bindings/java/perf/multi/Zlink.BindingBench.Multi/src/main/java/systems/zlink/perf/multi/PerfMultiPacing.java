/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.util.Locale;
import systems.zlink.perf.PerfUtil;

final class PerfMultiPacing {
    static final int MAX_WAIT_MS = 50;
    static final int MAX_BURST_PER_SENDER = 64;
    static final long NS_PER_MS = 1_000_000L;
    static final long SETTLE_NS = 500_000_000L;
    static final long NS_PER_SECOND = 1_000_000_000L;
    private static final double TARGET_RATE_FRACTION = 0.8d;

    private PerfMultiPacing() {}

    static double targetRate(long activeReceived, int activeSeconds) {
        return activeReceived / (double) activeSeconds * TARGET_RATE_FRACTION;
    }

    record Schedule(long epoch, double rate) {
        long dueAt(long submitted) {
            return epoch + (long) (submitted * (double) NS_PER_SECOND / rate);
        }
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
                + ",paced_received_rate,%.12g,caught_up,no,catch_up_seconds,-1%n",
            config.pattern(), config.size(), activeAccepted / activeSeconds,
            targetRate, pacedAccepted, late, activeReceived / activeSeconds, pacedReceivedRate);
    }

    static void requireSamples(PerfUtil.Metrics metrics) {
        if (metrics.latencySampleCount() == 0) {
            throw new NoLatencySamples();
        }
    }

    static final class NoLatencySamples extends RuntimeException {}
}
