/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.shared;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/** Stamp plus string shape for the 64-byte ladder JSON cell. */
@JsonPropertyOrder({"d", "p", "r", "s"})
public record BenchSmallPayload(
        @JsonProperty("d") String displayName,
        @JsonProperty("p") int phase,
        @JsonProperty("r") long run,
        @JsonProperty("s") long seq) {
    private static final char[] BASE64URL =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".toCharArray();
    private static final long LOW_60_MASK = (1L << 60) - 1;

    public static BenchSmallPayload createStamped(long run, int phase, long seq, long monotonicNs) {
        return new BenchSmallPayload(encodeTimestamp(monotonicNs), BenchJsonStamp.encodePhase(phase),
                BenchJsonStamp.encodeRun(run), BenchJsonStamp.encodeSequence(seq));
    }

    public boolean hasExpectedStamp(long runId, byte expectedPhase, long index) {
        return BenchJsonStamp.matches(run, phase, seq, runId, expectedPhase, index);
    }

    public void requireValidStamp() {
        BenchJsonStamp.requireValid(run, phase, seq);
    }

    public static String encodeTimestamp(long monotonicNs) {
        long value = monotonicNs & LOW_60_MASK;
        char[] encoded = new char[10];
        for (int index = encoded.length - 1; index >= 0; index--) {
            encoded[index] = BASE64URL[(int) (value & 0x3f)];
            value >>>= 6;
        }
        return new String(encoded);
    }

    public long timestampNs() {
        if (displayName.length() != 10) {
            throw new IllegalArgumentException("small timestamp must be 10 base64url characters");
        }
        long value = 0;
        for (int index = 0; index < displayName.length(); index++) {
            char character = displayName.charAt(index);
            int digit = character >= 'A' && character <= 'Z' ? character - 'A'
                    : character >= 'a' && character <= 'z' ? character - 'a' + 26
                    : character >= '0' && character <= '9' ? character - '0' + 52
                    : character == '-' ? 62 : character == '_' ? 63 : -1;
            if (digit < 0) {
                throw new IllegalArgumentException("invalid small timestamp base64url character");
            }
            value = (value << 6) | digit;
        }
        return value;
    }

    public static long elapsedSince(long monotonicNs, long sentTimestampNs) {
        return (monotonicNs - sentTimestampNs) & LOW_60_MASK;
    }

    public static BenchSmallPayload fixtureValue() {
        return createStamped(123, 1, 456, 0);
    }
}
