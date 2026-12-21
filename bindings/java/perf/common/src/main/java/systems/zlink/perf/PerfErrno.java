/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;

import systems.zlink.internal.NativeErrorCodes;

public final class PerfErrno {
    public static final int EINTR = NativeErrorCodes.EINTR;
    public static final int EAGAIN = NativeErrorCodes.EAGAIN;
    public static final int ENOTCONN = NativeErrorCodes.ENOTCONN;
    public static final int ETIMEDOUT = NativeErrorCodes.ETIMEDOUT;
    public static final int EHOSTUNREACH = NativeErrorCodes.EHOSTUNREACH;
    public static final int EWOULDBLOCK_WIN = 10035;
    public static final int ENOTCONN_WIN = 10057;
    public static final int EHOSTUNREACH_WIN = 10065;

    private PerfErrno() {
    }

    public static boolean isRetryableRecv(int errno) {
        return errno == EAGAIN
            || errno == EINTR
            || errno == ETIMEDOUT
            || errno == EWOULDBLOCK_WIN;
    }
}
