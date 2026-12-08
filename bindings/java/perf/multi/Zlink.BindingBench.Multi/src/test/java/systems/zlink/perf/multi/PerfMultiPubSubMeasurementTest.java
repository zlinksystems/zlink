/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;
import static systems.zlink.perf.PerfUtil.PHASE_WARMUP;

import org.junit.jupiter.api.Test;

import systems.zlink.perf.PerfUtil;

class PerfMultiPubSubMeasurementTest {
    private static final long EPOCH = 1_000_000_000L;
    private static final long WINDOW = 500_000_000L;
    private static final PerfUtil.Config CONFIG =
            new PerfUtil.Config(
                    "multi", "PUBSUB", "tcp", 64, 1, "", 2, 1, 0, 0, 0, 0, 200, 200, 1_000, 1_000,
                    128, 0);

    @Test
    void samplesOnlyAfterAFullWindowWithAtMostOneScheduledMessageMissing() {
        var paced = new PerfMultiPubSub.PacedReceive(CONFIG, 2 * WINDOW, 4);
        var metrics = new PerfUtil.Metrics(CONFIG);
        for (int subscriber = 0; subscriber < CONFIG.clients(); subscriber++) {
            assertFalse(paced.record(subscriber, header(PHASE_WARMUP), EPOCH, metrics));
        }
        assertFalse(paced.observe(EPOCH));
        for (int subscriber = 0; subscriber < CONFIG.clients(); subscriber++) {
            assertFalse(paced.record(subscriber, header(PHASE_LATENCY), EPOCH + 1, metrics));
        }
        assertFalse(paced.observe(EPOCH + WINDOW - 1));
        assertTrue(paced.observe(EPOCH + WINDOW));
        assertFalse(paced.record(0, header(PHASE_WARMUP), EPOCH + WINDOW, metrics));
        assertTrue(paced.record(0, header(PHASE_LATENCY), EPOCH + WINDOW, metrics));
    }

    @Test
    void aLaggingSubscriberPreventsCatchUpBeforeTheDeadline() {
        var paced = new PerfMultiPubSub.PacedReceive(CONFIG, WINDOW, 4);
        var metrics = new PerfUtil.Metrics(CONFIG);
        assertFalse(paced.record(0, header(PHASE_WARMUP), EPOCH, metrics));
        assertFalse(paced.record(1, header(PHASE_WARMUP), EPOCH, metrics));
        assertFalse(paced.observe(EPOCH));
        assertFalse(paced.record(0, header(PHASE_WARMUP), EPOCH + 1, metrics));
        assertFalse(paced.record(0, header(PHASE_WARMUP), EPOCH + 1, metrics));
        assertFalse(paced.observe(EPOCH + WINDOW));
        assertFalse(paced.record(1, header(PHASE_LATENCY), EPOCH + WINDOW + 1, metrics));
        assertFalse(paced.observe(EPOCH + WINDOW + 1));
    }

    @Test
    void invalidLatencyRetainsThroughputAndBandwidth() {
        var metrics = new PerfUtil.Metrics(CONFIG);
        for (int index = 0; index < 1_000; index++) {
            metrics.recordEvent();
        }
        String result =
                metrics.finishMulti(CONFIG)
                        .withInvalidLatency("receiver_not_caught_up_by_deadline")
                        .toLine("current");
        assertTrue(result.contains(",throughput,1000.000"));
        assertTrue(result.contains(",bandwidth,0.064"));
        for (String metric : new String[] {"latency", "latency_p95", "latency_p99"}) {
            assertTrue(
                    result.contains("," + metric + ",invalid:receiver_not_caught_up_by_deadline"));
        }
    }

    private static PerfUtil.Header header(int phase) {
        return new PerfUtil.Header((byte) phase, 0, EPOCH);
    }
}
