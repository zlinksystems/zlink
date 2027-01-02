/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;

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

    @Test
    void matchesOffsetDateTimeAcrossFractionsLeapYearsLeapSecondsInvalidInputsAndOffsets() {
        List<String> inputs =
                List.of(
                        // 0..9 fractional digits (and boundary nanosecond values)
                        "2026-02-03T04:05:06Z",
                        "2026-02-03T04:05:06.1Z",
                        "2026-02-03T04:05:06.12Z",
                        "2026-02-03T04:05:06.123Z",
                        "2026-02-03T04:05:06.1234Z",
                        "2026-02-03T04:05:06.12345Z",
                        "2026-02-03T04:05:06.123456Z",
                        "2026-02-03T04:05:06.1234567Z",
                        "2026-02-03T04:05:06.12345678Z",
                        "2026-02-03T04:05:06.123456789Z",
                        "2026-02-03T04:05:06.000000000Z",
                        "2026-02-03T04:05:06.000000001Z",
                        "2026-02-03T04:05:06.999999999Z",
                        // Invalid fractional digits (0 after dot, 10 digits, non-digit)
                        "2026-02-03T04:05:06.Z",
                        "2026-02-03T04:05:06.1234567890Z",
                        "2026-02-03T04:05:06.12aZ",
                        // Leap years & non-leap century boundaries
                        "0000-01-01T00:00:00Z",
                        "0000-02-29T12:34:56.789Z",
                        "0000-03-01T00:00:00Z",
                        "1900-02-28T23:59:59.999Z",
                        "1900-02-29T00:00:00Z",
                        "1900-03-01T00:00:00Z",
                        "1969-12-31T23:59:59.999999999Z",
                        "1970-01-01T00:00:00.000Z",
                        "2000-02-29T00:00:00Z",
                        "2000-03-01T00:00:00Z",
                        "2024-02-29T23:59:59.999Z",
                        "2024-03-01T00:00:00Z",
                        "2026-02-29T00:00:00Z",
                        "2100-02-28T23:59:59Z",
                        "2100-02-29T00:00:00Z",
                        "2100-03-01T00:00:00Z",
                        "2400-02-29T12:00:00Z",
                        "9999-12-31T23:59:59.999999999Z",
                        // Leap seconds (rejected by OffsetDateTime.parse)
                        "2016-12-31T23:59:60Z",
                        "2016-12-31T23:59:60.000Z",
                        "2015-06-30T23:59:60Z",
                        // Invalid dates and times
                        "2026-00-10T00:00:00Z",
                        "2026-13-10T00:00:00Z",
                        "2026-01-00T00:00:00Z",
                        "2026-01-32T00:00:00Z",
                        "2026-04-31T00:00:00Z",
                        "2026-06-31T00:00:00Z",
                        "2026-09-31T00:00:00Z",
                        "2026-11-31T00:00:00Z",
                        "2026-02-03T24:00:00Z",
                        "2026-02-03T04:60:00Z",
                        "2026-02-03T04:05:60Z",
                        "2026-02-03T-1:05:06Z",
                        "2026/02/03T04:05:06Z",
                        "2026-02-03 04:05:06Z",
                        "2026-02-03T04:05:06ZZ",
                        " 2026-02-03T04:05:06Z",
                        "2026-02-03T04:05:06Z ",
                        "2026-02-03T04:05Z",
                        // Offsets and non-canonical forms handled via OffsetDateTime fallback
                        "2026-02-03T04:05:06+00:00",
                        "2026-02-03T04:05:06-00:00",
                        "2026-02-03T13:05:06.070+09:00",
                        "2026-02-03T04:05:06.1234567-05:30",
                        "2026-02-03T04:05:06+18:00",
                        "2026-02-03T04:05:06-18:00",
                        "2026-02-03T04:05:06+09:00:30",
                        "2026-02-03t04:05:06.070z",
                        "+10000-01-01T00:00:00Z",
                        "-0001-01-01T00:00:00Z");

        for (String input : inputs) {
            assertMatchesOffsetDateTime(input);
        }

        // Sweep every day across a 400-year Gregorian cycle (1999..2401) at month boundaries.
        for (int year = 1999; year <= 2401; year++) {
            for (int month = 1; month <= 12; month++) {
                String first = String.format("%04d-%02d-01T00:00:00.000Z", year, month);
                String end28 = String.format("%04d-%02d-28T23:59:59.999Z", year, month);
                String end29 = String.format("%04d-%02d-29T12:00:00Z", year, month);
                String end30 = String.format("%04d-%02d-30T12:00:00Z", year, month);
                String end31 = String.format("%04d-%02d-31T12:00:00Z", year, month);
                assertMatchesOffsetDateTime(first);
                assertMatchesOffsetDateTime(end28);
                assertMatchesOffsetDateTime(end29);
                assertMatchesOffsetDateTime(end30);
                assertMatchesOffsetDateTime(end31);
            }
        }
    }

    private static void assertMatchesOffsetDateTime(String input) {
        Instant expected;
        try {
            expected = OffsetDateTime.parse(input).toInstant();
        } catch (DateTimeParseException ignored) {
            expected = null;
        }
        assertEquals(expected, ZLinkRequestDeadline.parse(input), "mismatch for input: " + input);
    }
}
