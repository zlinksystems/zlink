/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;

import org.junit.jupiter.api.Test;

final class InflightWindowTest {
    @Test
    void tracksPeakAndTimeWeightedMeanWithoutLocking() {
        var window = new InflightWindow(100L, 200L);
        // Op 1 in flight [100, 150) -> 50 ns.
        window.begin(100L);
        // Op 2 in flight [120, 240) -> clamped to [120, 200) -> 80 ns.
        window.begin(120L);
        assertEquals(2, window.peak());
        window.complete(100L, 150L);
        window.complete(120L, 240L);
        // Op 3 issued after end contributes nothing.
        window.begin(210L);
        window.complete(210L, 230L);

        Map<String, Object> metrics = window.metrics();
        assertEquals("2", metrics.get("load.inflight.max"));
        assertEquals(1.3, (Double) metrics.get("load.inflight.mean"), 1e-12);
    }
}
