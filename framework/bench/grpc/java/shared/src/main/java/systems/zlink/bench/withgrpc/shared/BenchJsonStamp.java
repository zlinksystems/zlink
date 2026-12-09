/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.shared;

/** Fixed-width benchmark stamps shared by the two JSON shapes. */
public final class BenchJsonStamp {
    private static final long RUN_BASE = 1_000_000_000L;
    private static final long RUN_LIMIT = 9_000_000_000L;
    private static final long SEQ_BASE = 1_000_000_000_000_000L;
    private static final long STREAM_STRIDE = 1_000_000_000_000L;
    private static final int STREAM_LIMIT = 900;
    private static final long TIMESTAMP_BASE = 1_000_000_000_000_000_000L;

    private BenchJsonStamp() {}

    public static long sequenceIndex(int stream, long ordinal) {
        return bounded(stream, STREAM_LIMIT, "stream") * STREAM_STRIDE
                + bounded(ordinal, STREAM_STRIDE, "ordinal");
    }

    static long encodeRun(long run) {
        return RUN_BASE + bounded(run, RUN_LIMIT, "run");
    }

    static long encodeSequence(long index) {
        return SEQ_BASE + bounded(index, STREAM_LIMIT * STREAM_STRIDE, "sequence index");
    }

    static int encodePhase(int phase) {
        return (int) bounded(phase, 2, "phase");
    }

    static long timestamp(long monotonicNs) {
        return Math.addExact(TIMESTAMP_BASE, bounded(monotonicNs, Long.MAX_VALUE, "monotonic time"));
    }

    static boolean hasValidTimestamp(long encoded) {
        return encoded >= TIMESTAMP_BASE;
    }

    static void requireTimestamp(long encoded) {
        if (!hasValidTimestamp(encoded)) {
            throw new IllegalArgumentException("JSON benchmark sentNs is out of range");
        }
    }

    static void requireValid(long run, long phase, long seq) {
        if (run < RUN_BASE || run >= RUN_BASE + RUN_LIMIT
                || seq < SEQ_BASE || seq >= SEQ_BASE + STREAM_LIMIT * STREAM_STRIDE
                || phase < 0 || phase > 1) {
            throw new IllegalArgumentException("invalid JSON benchmark stamp");
        }
    }

    static boolean matches(long run, long phase, long seq, long runId, byte expectedPhase, long index) {
        return run == encodeRun(runId) && phase == encodePhase(expectedPhase)
                && seq == encodeSequence(index);
    }

    private static long bounded(long value, long limit, String field) {
        if (value < 0 || value >= limit) {
            throw new IllegalArgumentException("JSON benchmark " + field + " is out of range");
        }
        return value;
    }
}
