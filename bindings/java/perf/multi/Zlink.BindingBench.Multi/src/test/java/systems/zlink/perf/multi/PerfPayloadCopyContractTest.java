package systems.zlink.perf.multi;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.perf.PerfUtil;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class PerfPayloadCopyContractTest {
    private static final int MESSAGE_SIZE = 64;
    private static final byte PHASE = (byte) PerfUtil.PHASE_ACTIVE;

    @Test
    void preparedBufferIsStampedAndCopiedAsFreshFullFrames() {
        byte[] prepared = PerfUtil.preparePayloadBuffer(MESSAGE_SIZE);
        byte padding = prepared[PerfUtil.HEADER_SIZE];
        try (Message first = PerfUtil.payload(prepared, MESSAGE_SIZE, PHASE,
                 0x1020304050607080L, 0x1122334455667788L);
             Message second = PerfUtil.payload(prepared, MESSAGE_SIZE, PHASE,
                 0x0102030405060708L, 0x8877665544332211L)) {
            assertNotSame(first, second, "each send must get a new Message");
            assertEquals(MESSAGE_SIZE, first.size());
            assertEquals(MESSAGE_SIZE, second.size());
            assertHeader(first, 0x1020304050607080L, 0x1122334455667788L);
            assertHeader(second, 0x0102030405060708L, 0x8877665544332211L);
            for (int index = PerfUtil.HEADER_SIZE; index < MESSAGE_SIZE;
                 index++) {
                assertEquals(padding, first.readByte(index));
                assertEquals(padding, second.readByte(index));
            }

            first.writeByte(PerfUtil.HEADER_SIZE, (byte) (padding ^ 0x7f));
            assertEquals(padding, prepared[PerfUtil.HEADER_SIZE]);
            assertEquals(padding, second.readByte(PerfUtil.HEADER_SIZE));
        }
    }

    @Test
    void eachCopyIsIndependentFromBufferAndOtherMessages() {
        byte[] prepared = PerfUtil.preparePayloadBuffer(MESSAGE_SIZE);
        byte padding = prepared[PerfUtil.HEADER_SIZE];
        try (Message first = PerfUtil.payload(prepared, MESSAGE_SIZE, PHASE,
                 31L, 41L);
             Message second = PerfUtil.payload(prepared, MESSAGE_SIZE, PHASE,
                 32L, 42L)) {
            first.writeByte(PerfUtil.HEADER_SIZE, (byte) (padding ^ 0x7f));
            assertEquals(padding, prepared[PerfUtil.HEADER_SIZE]);
            assertEquals(padding, second.readByte(PerfUtil.HEADER_SIZE));
        }
    }

    @Test
    void malformedMeasurementFramesAreExcludedAndNextValidFrameDecodes() {
        byte[] prepared = PerfUtil.preparePayloadBuffer(MESSAGE_SIZE);
        try (Message valid = PerfUtil.payload(prepared, MESSAGE_SIZE, PHASE, 1L, 10L);
             Message badHeader = PerfUtil.payload(prepared, MESSAGE_SIZE, PHASE, 2L, 10L);
             Message shortPayload = new Message(MESSAGE_SIZE - 1);
             Message empty = PerfUtil.measurementTail();
             Message nonEmpty = new Message(1)) {
            badHeader.writeIntLe(0, 0);
            List<Message> wrongPartCount = PerfUtil.measurementPartCount() == 2
                ? List.of(valid) : List.of(valid, empty);
            assertNull(measurementHeader(wrongPartCount));
            if (PerfUtil.measurementPartCount() == 2) {
                assertNull(measurementHeader(List.of(valid, nonEmpty)));
            }
            assertNull(measurementHeader(measurementParts(shortPayload, empty)));
            assertNull(measurementHeader(measurementParts(badHeader, empty)));
            assertNotNull(measurementHeader(measurementParts(valid, empty)));
        }
    }

    private static List<Message> measurementParts(Message payload, Message empty) {
        return PerfUtil.measurementPartCount() == 2 ? List.of(payload, empty) : List.of(payload);
    }

    private static PerfUtil.Header measurementHeader(List<Message> parts) {
        return PerfUtil.decodeHeader(PerfUtil.measurementPayload(parts), MESSAGE_SIZE, 20L);
    }

    private static void assertHeader(Message frame, long sequence,
                                     long timestamp) {
        assertEquals(0x5A4C4E4B, frame.readIntLe(0));
        assertEquals(PerfUtil.runId(), frame.readIntLe(4));
        assertEquals(PHASE, frame.readByte(8));
        assertEquals(MESSAGE_SIZE, frame.readIntLe(9));
        assertEquals(sequence, frame.readLongLe(13));
        assertEquals(timestamp, frame.readLongLe(21));
    }
}
