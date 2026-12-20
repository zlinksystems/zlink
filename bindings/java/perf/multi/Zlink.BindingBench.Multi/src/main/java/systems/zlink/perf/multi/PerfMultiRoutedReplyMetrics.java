/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_DRAIN_FENCE;
import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.perf.PerfUtil;

/** Classifies replies on the routed client's poller thread. */
final class PerfMultiRoutedReplyMetrics {
    private final PerfUtil.Metrics metrics;
    private final int size;
    private final long activeEnd;
    private final long latencyNs;
    private int phase = PHASE_ACTIVE;
    private long sampleStart;
    private long sampleEnd;
    private long pacedReceived;

    PerfMultiRoutedReplyMetrics(PerfUtil.Metrics metrics, int size,
                                long activeEnd, long latencyNs) {
        this.metrics = metrics;
        this.size = size;
        this.activeEnd = activeEnd;
        this.latencyNs = latencyNs;
    }

    void startFence() {
        phase = PHASE_DRAIN_FENCE;
    }

    long startPaced(long epoch) {
        phase = PHASE_LATENCY;
        sampleStart = epoch + PerfMultiPacing.SETTLE_NS;
        sampleEnd = sampleStart + latencyNs;
        return sampleEnd;
    }

    /** Returns true when this echo retires an admission in the current phase. */
    boolean recordReply(Message payload, long receivedAt) {
        if (phase == PHASE_ACTIVE) {
            if (PerfUtil.headerPhase(payload, size) != PHASE_ACTIVE) {
                return false;
            }
            if (receivedAt < activeEnd) {
                metrics.recordEvent();
            }
            return true;
        }

        if (phase == PHASE_DRAIN_FENCE) {
            if (PerfUtil.headerPhase(payload, size) != PHASE_DRAIN_FENCE) {
                throw new IllegalStateException("invalid drain fence echo");
            }
            return true;
        }

        PerfUtil.Header header = PerfUtil.decodeHeader(payload, size, receivedAt);
        if (header == null || header.phase() != PHASE_LATENCY) {
            return false;
        }
        if (inSampleWindow(receivedAt)) {
            pacedReceived++;
        }
        long sentAt = header.sentTsNanos();
        if (inSampleWindow(sentAt) && receivedAt >= sentAt) {
            metrics.recordLatencySampleNanos((receivedAt - sentAt) / 2L);
        }
        return true;
    }

    long pacedReceived() {
        return pacedReceived;
    }

    private boolean inSampleWindow(long timestamp) {
        return timestamp >= sampleStart && timestamp < sampleEnd;
    }
}
