package systems.zlink.framework.runtime.messaging;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;

/**
 * The text of {@code ChannelHeader.deadline}: the UTC time at which the caller's own timeout ends.
 *
 * <p>Writes {@code yyyy-MM-ddTHH:mm:ss.SSSZ}. Reads every offset and fraction that the other
 * languages write.
 */
public final class ZLinkRequestDeadline {
    private static final int LAST_FOUR_DIGIT_YEAR = 9999;
    private static final long DAYS_0000_TO_1970 = 719_528L;
    private static final long SECONDS_PER_DAY = 86_400L;
    private static final int[] POW10 = {
        1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000
    };

    private ZLinkRequestDeadline() {}

    /** The deadline of a request that starts now, or null when it is beyond the text format. */
    public static String after(Duration timeout) {
        try {
            return format(Math.addExact(System.currentTimeMillis(), timeout.toMillis()));
        } catch (ArithmeticException | java.time.DateTimeException beyondTheFormat) {
            return null;
        }
    }

    static String format(long epochMillis) {
        LocalDateTime time =
                LocalDateTime.ofEpochSecond(Math.floorDiv(epochMillis, 1000L), 0, ZoneOffset.UTC);
        if (time.getYear() < 0 || time.getYear() > LAST_FOUR_DIGIT_YEAR) return null;
        byte[] text = new byte[24];
        digits(text, 0, 4, time.getYear());
        text[4] = '-';
        digits(text, 5, 2, time.getMonthValue());
        text[7] = '-';
        digits(text, 8, 2, time.getDayOfMonth());
        text[10] = 'T';
        digits(text, 11, 2, time.getHour());
        text[13] = ':';
        digits(text, 14, 2, time.getMinute());
        text[16] = ':';
        digits(text, 17, 2, time.getSecond());
        text[19] = '.';
        digits(text, 20, 3, (int) Math.floorMod(epochMillis, 1000L));
        text[23] = 'Z';
        return new String(text, StandardCharsets.ISO_8859_1);
    }

    private static void digits(byte[] text, int offset, int count, int value) {
        for (int index = offset + count - 1; index >= offset; index--) {
            text[index] = (byte) ('0' + value % 10);
            value /= 10;
        }
    }

    /** Null when the text is absent or is not a time with an offset. */
    public static Instant parse(String text) {
        if (text == null || text.isEmpty()) return null;
        Instant fast = tryParseUtcIso(text);
        if (fast != null) {
            return fast;
        }
        try {
            return OffsetDateTime.parse(text).toInstant();
        } catch (DateTimeParseException unreadable) {
            return null;
        }
    }

    /**
     * Allocation-free fast path for ISO-8601 UTC {@code yyyy-MM-ddTHH:mm:ss[.f{1..9}]Z} (only the
     * returned {@link Instant} is allocated). Returns {@code null} for any other form so the caller
     * falls back to {@link OffsetDateTime#parse}.
     */
    private static Instant tryParseUtcIso(String text) {
        int len = text.length();
        // Minimum: yyyy-MM-ddTHH:mm:ssZ (20). Maximum: yyyy-MM-ddTHH:mm:ss.nnnnnnnnnZ (30).
        if (len < 20 || len > 30 || text.charAt(len - 1) != 'Z') {
            return null;
        }
        if (text.charAt(4) != '-'
                || text.charAt(7) != '-'
                || text.charAt(10) != 'T'
                || text.charAt(13) != ':'
                || text.charAt(16) != ':') {
            return null;
        }
        int year = parseDigits(text, 0, 4);
        int month = parseDigits(text, 5, 2);
        int day = parseDigits(text, 8, 2);
        int hour = parseDigits(text, 11, 2);
        int minute = parseDigits(text, 14, 2);
        int second = parseDigits(text, 17, 2);
        if (year < 0
                || month < 1
                || month > 12
                || day < 1
                || hour < 0
                || hour > 23
                || minute < 0
                || minute > 59
                || second < 0
                || second > 59) {
            return null;
        }
        boolean leap = isLeapYear(year);
        if (day > daysInMonth(month, leap)) {
            return null;
        }
        int nanos = 0;
        if (len > 20) {
            if (text.charAt(19) != '.') {
                return null;
            }
            int fracLen = len - 21;
            if (fracLen < 1 || fracLen > 9) {
                return null;
            }
            int frac = parseDigits(text, 20, fracLen);
            if (frac < 0) {
                return null;
            }
            nanos = frac * POW10[9 - fracLen];
        }
        long epochDay = toEpochDay(year, month, day, leap);
        long epochSecond = epochDay * SECONDS_PER_DAY + hour * 3_600L + minute * 60L + second;
        return Instant.ofEpochSecond(epochSecond, nanos);
    }

    private static int parseDigits(String text, int offset, int count) {
        int value = 0;
        int end = offset + count;
        for (int index = offset; index < end; index++) {
            int digit = text.charAt(index) - '0';
            if (digit < 0 || digit > 9) {
                return -1;
            }
            value = value * 10 + digit;
        }
        return value;
    }

    private static boolean isLeapYear(int year) {
        return (year & 3) == 0 && (year % 100 != 0 || year % 400 == 0);
    }

    private static int daysInMonth(int month, boolean leap) {
        return switch (month) {
            case 2 -> leap ? 29 : 28;
            case 4, 6, 9, 11 -> 30;
            default -> 31;
        };
    }

    private static long toEpochDay(int year, int month, int day, boolean leap) {
        long y = year;
        long total = 365L * y + (y + 3L) / 4L - (y + 99L) / 100L + (y + 399L) / 400L;
        total += (367L * month - 362L) / 12L;
        total += day - 1L;
        if (month > 2) {
            total--;
            if (!leap) {
                total--;
            }
        }
        return total - DAYS_0000_TO_1970;
    }
}
