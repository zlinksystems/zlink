/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

import org.junit.jupiter.api.Test;

final class ComparisonRequestTest {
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
}
