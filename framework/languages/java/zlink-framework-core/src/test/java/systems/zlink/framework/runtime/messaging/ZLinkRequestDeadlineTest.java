/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

final class ZLinkRequestDeadlineTest {
    private static final Instant TIME = Instant.parse("2026-02-03T04:05:06.070Z");

    @Test
    void writesUtcMillisecondsLikeTheOtherLanguages() {
        assertEquals("2026-02-03T04:05:06.070Z", ZLinkRequestDeadline.format(TIME.toEpochMilli()));
        assertEquals("1970-01-01T00:00:00.000Z", ZLinkRequestDeadline.format(0L));
        assertEquals("1969-12-31T23:59:59.999Z", ZLinkRequestDeadline.format(-1L));
        assertEquals(
                "2024-02-29T23:59:59.999Z",
                ZLinkRequestDeadline.format(
                        Instant.parse("2024-02-29T23:59:59.999Z").toEpochMilli()));

        var reference =
                DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                        .withZone(ZoneOffset.UTC);
        for (long day = 0; day < 366L * 5; day++) {
            long millis = TIME.toEpochMilli() + day * 86_399_123L;
            assertEquals(
                    reference.format(Instant.ofEpochMilli(millis)),
                    ZLinkRequestDeadline.format(millis));
        }
    }

    @Test
    void readsTheTextOfEveryLanguage() {
        // .NET: up to seven fraction digits without trailing zeros, and a numeric offset.
        assertEquals(TIME, ZLinkRequestDeadline.parse("2026-02-03T04:05:06.07+00:00"));
        assertEquals(
                Instant.parse("2026-02-03T04:05:06.1234567Z"),
                ZLinkRequestDeadline.parse("2026-02-03T04:05:06.1234567+00:00"));
        assertEquals(
                Instant.parse("2026-02-03T04:05:06Z"),
                ZLinkRequestDeadline.parse("2026-02-03T04:05:06+00:00"));
        // Node: always milliseconds.
        assertEquals(TIME, ZLinkRequestDeadline.parse("2026-02-03T04:05:06.070Z"));
        // C++: whole seconds.
        assertEquals(
                Instant.parse("2026-02-03T04:05:06Z"),
                ZLinkRequestDeadline.parse("2026-02-03T04:05:06Z"));
        // Another offset is the same instant.
        assertEquals(TIME, ZLinkRequestDeadline.parse("2026-02-03T13:05:06.070+09:00"));
    }

    @Test
    void unreadableTextIsNoDeadline() {
        assertNull(ZLinkRequestDeadline.parse(null));
        assertNull(ZLinkRequestDeadline.parse(""));
        assertNull(ZLinkRequestDeadline.parse("soon"));
        assertNull(ZLinkRequestDeadline.parse("2026-02-03T04:05:06"));
    }

    @Test
    void deadlineIsWhereTheTimeoutEnds() {
        Instant before = Instant.now();
        Instant deadline =
                ZLinkRequestDeadline.parse(ZLinkRequestDeadline.after(Duration.ofSeconds(30)));
        Instant after = Instant.now();

        assertTrue(!deadline.isBefore(before.plusSeconds(30).minusMillis(1)), deadline.toString());
        assertTrue(!deadline.isAfter(after.plusSeconds(30)), deadline.toString());
        assertNull(ZLinkRequestDeadline.after(Duration.ofSeconds(Long.MAX_VALUE)));
        assertNull(ZLinkRequestDeadline.after(Duration.ofDays(365L * 10_000)));
    }
}
