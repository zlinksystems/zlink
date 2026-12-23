/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

final class ComparisonRequestTest {
    @Test
    void cpuSecondsStopAtTheEndOfTheWindow() {
        long end = System.nanoTime() + 200_000_000L;
        long before = processCpuNanos();
        var cpuSeconds = Comparison.cpuSecondsUntil(end);
        while (!cpuSeconds.isDone()) Thread.onSpinWait();
        assertTrue(System.nanoTime() >= end, "the end value was read before the window ended");
        double atEnd = (processCpuNanos() - before) / 1e9;
        long drain = System.nanoTime() + 200_000_000L;
        while (System.nanoTime() < drain) Thread.onSpinWait();
        double measured = cpuSeconds.join();
        assertTrue(measured > 0 && measured <= atEnd, measured + " of " + atEnd + " CPU s");
    }

    private static long processCpuNanos() {
        return ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class).getProcessCpuTime();
    }

    @Test
    void reusesRequestWithoutChangingJsonAcrossPhases() throws Exception {
        String payload = Comparison.payload(1024);
        var request = Comparison.streamRequest("run", "cell", 3, "clock", payload);
        for (String phase : new String[] {"warmup", "measured"}) {
            long sequence = phase.equals("warmup") ? 7 : 8;
            long ticks = phase.equals("warmup") ? 101 : 202;
            var fresh =
                    Comparison.EchoRequest.create(
                            "run",
                            "cell",
                            phase,
                            3,
                            sequence,
                            Long.toString(ticks),
                            "clock",
                            payload);
            Comparison.setPhase(request, phase);
            assertArrayEquals(
                    Comparison.JSON.writeValueAsBytes(fresh),
                    Comparison.encodeOperation(
                            request, "cell", phase, 3, Long.toString(sequence), ticks));
        }
    }

    @Test
    void matchesFixedJsonLiteral() throws Exception {
        String[] expected = {
            "{\"runId\":\"run\",\"cellId\":\"cell\",\"resetSeq\":\"0\",\"phase\":\"warmup\",\"clientId\":3,\"sequence\":\"7\",\"correlationId\":\"cell/warmup/3/7\",\"sentTicks\":\"101\",\"clockDomainId\":\"clock\",\"returnSpotId\":null,\"returnChannel\":null,\"payload\":\"AQID\"}",
            "{\"runId\":\"run\",\"cellId\":\"cell\",\"resetSeq\":\"1\",\"phase\":\"measured\",\"clientId\":3,\"sequence\":\"8\",\"correlationId\":\"cell/measured/3/8\",\"sentTicks\":\"202\",\"clockDomainId\":\"clock\",\"returnSpotId\":null,\"returnChannel\":null,\"payload\":\"AQID\"}"
        };
        var request = Comparison.streamRequest("run", "cell", 3, "clock", "AQID");
        String[] phases = {"warmup", "measured"};
        for (int i = 0; i < phases.length; i++) {
            Comparison.setPhase(request, phases[i]);
            byte[] encoded =
                    Comparison.encodeOperation(
                            request,
                            "cell",
                            phases[i],
                            3,
                            Long.toString(7L + i),
                            101L * (i + 1));
            assertEquals(expected[i], new String(encoded, StandardCharsets.UTF_8));
        }
    }
}
