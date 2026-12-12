/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.perf.PerfUtil;

class PerfMultiSocketReqRepCompletionTest {
    private static final PerfUtil.Config CONFIG = PerfUtil.parseMultiArgs(new String[]{
        "--multi-client", "DEALER_ROUTER_REQREP", "tcp", "64",
        "--clients", "1", "--duration", "1"
    });
    private static final long ACTIVE_END = 2_000_000_000L;
    private static final long EPOCH = 3_000_000_000L;
    private static final long WINDOW_NS = 1_000_000_000L;
    private static final long SAMPLE_START = 3_500_000_000L;
    private static final long SAMPLE_END = SAMPLE_START + WINDOW_NS;

    private final PerfUtil.Metrics metrics = new PerfUtil.Metrics(CONFIG);
    private final PerfMultiSocketReqRep.CompletionMetrics completions =
        new PerfMultiSocketReqRep.CompletionMetrics(metrics, CONFIG.size(),
            ACTIVE_END, WINDOW_NS);

    @Test
    void activeAndPacedRepliesShareLatencySamples() {
        complete(PHASE_ACTIVE, ACTIVE_END - 4_000, ACTIVE_END - 2_000);
        assertEquals(1, metrics.eventCount(), "active event count");
        assertEquals(1, metrics.latencySampleCount(), "active latency sample count");
        assertEquals(1_000.0, metrics.latencyPercentilesNanos(0.99)[0]);

        complete(PHASE_ACTIVE, ACTIVE_END - 1, ACTIVE_END);
        assertEquals(1, metrics.eventCount(), "active deadline is exclusive");

        completions.startPaced(EPOCH);
        complete(PHASE_LATENCY, SAMPLE_START, SAMPLE_START + 6_000);
        assertEquals(1, metrics.eventCount());
        assertEquals(2, metrics.latencySampleCount());
        assertEquals(2_000.0, metrics.latencyPercentilesNanos(0.50)[0]);
    }

    @Test
    void heavySocketActiveReplyCountsOneEventAndNoLatencySample() {
        try (Message payload = PerfUtil.payloadTemplate(CONFIG.size())) {
            PerfUtil.writePayload(payload, payload.size(), (byte) PHASE_ACTIVE, ACTIVE_END - 4_000);
            completions.recordCompletion(payload, ACTIVE_END - 2_000, false);
        }
        assertEquals(1, metrics.eventCount(), "active event count");
        assertEquals(0, metrics.latencySampleCount(), "heavy active replies must not add samples");
    }

    @Test
    void pacedReplySentInWindowAddsOnlyOneHalfRttSample() {
        assertEquals(SAMPLE_END, completions.startPaced(EPOCH));
        complete(PHASE_LATENCY, SAMPLE_END - 1, SAMPLE_END + 1_999);

        assertEquals(0, metrics.eventCount());
        assertEquals(1, metrics.latencySampleCount());
        assertEquals(1_000.0, metrics.latencyPercentilesNanos(0.99)[0]);
    }

    @Test
    void pacedRepliesSentOutsideWindowDoNotAddSamples() {
        completions.startPaced(EPOCH);
        complete(PHASE_LATENCY, SAMPLE_START - 1, SAMPLE_START);
        complete(PHASE_LATENCY, SAMPLE_END, SAMPLE_END + 1);

        assertEquals(0, metrics.eventCount());
        assertEquals(0, metrics.latencySampleCount());

        complete(PHASE_LATENCY, SAMPLE_START, SAMPLE_START + 2);
        assertEquals(1, metrics.latencySampleCount(), "sample start is inclusive");
    }

    private void complete(int phase, long sentAt, long receivedAt) {
        try (Message payload = PerfUtil.payloadTemplate(CONFIG.size())) {
            PerfUtil.writePayload(payload, payload.size(), (byte) phase, sentAt);
            completions.recordCompletion(payload, receivedAt);
        }
    }
}
