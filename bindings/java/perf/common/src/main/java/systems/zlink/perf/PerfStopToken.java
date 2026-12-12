/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;

import systems.zlink.contracts.messaging.Message;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Wire-level stop token used by the multi suite. */
public final class PerfStopToken {
    /** Literal stop-token byte sequence, shared across all bindings. */
    public static final byte[] BYTES =
        "__zlink_perf_stop__".getBytes(StandardCharsets.UTF_8);

    private PerfStopToken() {
    }

    /** Returns {@code true} if the supplied bytes are exactly the stop token. */
    // A stop token is a protocol boundary sent with a blocking submit; bound one
    // attempt and the attempt count like C perf_common.hpp perf_stop_send_*.
    public static final java.time.Duration SEND_TIMEOUT = java.time.Duration.ofMillis(2000);
    public static final int SEND_MAX_ATTEMPTS = 5;

    public static boolean isStopToken(byte[] data) {
        return data != null && Arrays.equals(data, BYTES);
    }

    /** Returns {@code true} if the message frame contents are the stop token. */
    public static boolean isStopTokenMessage(Message message) {
        if (message == null) {
            return false;
        }
        if (message.size() != BYTES.length) {
            return false;
        }
        return Arrays.equals(message.data(), BYTES);
    }

    /** Allocates a new {@link Message} carrying the stop-token bytes. */
    public static Message newMessage() {
        return Message.from(BYTES);
    }

}
