/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.shared;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/** Stamp plus string shape for the 64-byte ladder JSON cell. */
@JsonPropertyOrder({"displayName", "phase", "run", "seq"})
public record BenchSmallPayload(String displayName, long phase, long run, long seq) {
    public static BenchSmallPayload fixtureValue() {
        return new BenchSmallPayload("xxxxxxxxxx", 1, 123, 456);
    }
}
