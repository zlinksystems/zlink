/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

class PerfMetricsCollectorTest {
    @Test
    void stripeStorageStaysFixedAcrossRecordingThreads() throws Exception {
        PerfMetricsCollector metrics = new PerfMetricsCollector("multi");
        int processors = Runtime.getRuntime().availableProcessors();
        var field = PerfMetricsCollector.class.getDeclaredField("stripes");
        field.setAccessible(true);
        Object[] stripes = (Object[]) field.get(metrics);
        Object[] initial = stripes.clone();
        assertEquals(processors, initial.length);

        for (int i = 0; i <= processors; i++) {
            Thread worker = Thread.ofPlatform().start(() -> metrics.recordNanos(100));
            worker.join();
        }

        assertSame(stripes, field.get(metrics));
        assertArrayEquals(initial, stripes);
        assertEquals(processors + 1, metrics.eventCount());
        assertEquals(processors + 1, metrics.latencySampleCount());
        assertEquals(100.0, metrics.latencyPercentilesNanos(new double[]{0.99})[0]);
    }
}
