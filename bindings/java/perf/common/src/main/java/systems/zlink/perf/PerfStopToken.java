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
