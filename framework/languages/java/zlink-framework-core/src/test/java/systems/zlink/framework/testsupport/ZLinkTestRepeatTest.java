package systems.zlink.framework.testsupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

final class ZLinkTestRepeatTest {
    private static final int FULL_COUNT = 3;

    @Test
    void oneSelectsTheFullCount() {
        assertTrue(ZLinkTestRepeat.isFull("1"));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "0", "true"})
    void otherSettingsSelectOneRepetition(String setting) {
        assertFalse(ZLinkTestRepeat.isFull(setting));
    }

    @RepeatTest(FULL_COUNT)
    void nameShowsWhetherTheRunIsReduced(RepetitionInfo repetition, TestInfo test) {
        int total = ZLinkTestRepeat.count(FULL_COUNT);
        assertEquals(total, repetition.getTotalRepetitions());
        assertEquals(
                "repetition "
                        + repetition.getCurrentRepetition()
                        + " of "
                        + total
                        + (total == FULL_COUNT ? "" : " (full 3)"),
                test.getDisplayName());
    }
}
