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
        try {
            return OffsetDateTime.parse(text).toInstant();
        } catch (DateTimeParseException unreadable) {
            return null;
        }
    }
}
