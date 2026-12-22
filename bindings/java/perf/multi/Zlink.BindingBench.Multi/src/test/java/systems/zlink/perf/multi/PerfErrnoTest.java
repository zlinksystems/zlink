/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import org.junit.jupiter.api.Test;
import systems.zlink.internal.NativeErrorCodes;
import systems.zlink.perf.PerfErrno;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PerfErrnoTest {
    @Test
    void constantsMatchNativeErrorCodes() {
        assertEquals(NativeErrorCodes.EINTR, PerfErrno.EINTR);
        assertEquals(NativeErrorCodes.EAGAIN, PerfErrno.EAGAIN);
        assertEquals(NativeErrorCodes.ENOTCONN, PerfErrno.ENOTCONN);
        assertEquals(NativeErrorCodes.ETIMEDOUT, PerfErrno.ETIMEDOUT);
        assertEquals(NativeErrorCodes.EHOSTUNREACH, PerfErrno.EHOSTUNREACH);
    }
}
