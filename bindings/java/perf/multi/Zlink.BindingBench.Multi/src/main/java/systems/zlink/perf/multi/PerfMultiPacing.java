/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

final class PerfMultiPacing {
    static final int MAX_WAIT_MS = 50;
    static final long SETTLE_NS = 500_000_000L;
    private static final double TARGET_RATE_FRACTION = 0.8d;

    private PerfMultiPacing() {}

    static double targetRate(long activeReceived, int activeSeconds) {
        return activeReceived / (double) activeSeconds * TARGET_RATE_FRACTION;
    }
}
