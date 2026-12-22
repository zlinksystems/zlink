/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contracts.errors;

import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.internal.NativeErrorCodes;
/** Thrown when submitting a send or publish fails. */
public final class ZlinkSubmitException
  extends TypedZlinkException {
    public ZlinkSubmitException(SubmitResult result) {
        this(result, 0);
    }

    public ZlinkSubmitException(SubmitResult result, int nativeErrno) {
        super(result, result.value(), nativeErrno);
    }

    public SubmitResult getResult() {
        return (SubmitResult) result();
    }

    /**
     * Returns {@code true} when Core rejected the submission because the message exceeded the
     * configured {@code maxMessageSize} ({@code INVALID_ARGUMENT} with {@code EMSGSIZE}).
     */
    public boolean isMessageTooLarge() {
        return getResult() == SubmitResult.INVALID_ARGUMENT
            && getNativeErrno() == NativeErrorCodes.EMSGSIZE;
    }
}
