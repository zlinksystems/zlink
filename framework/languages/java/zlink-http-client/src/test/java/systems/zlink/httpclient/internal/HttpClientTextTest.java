/* SPDX-License-Identifier: Apache-2.0 */
package systems.zlink.httpclient.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import java.time.Duration;

final class HttpClientTextTest {
    @Test
    void normalizesSubMillisecondTimeoutToOneMillisecond() {
        assertEquals(Duration.ofMillis(1), HttpClientText.normalizeTimeout(Duration.ofNanos(1)));
    }
}
