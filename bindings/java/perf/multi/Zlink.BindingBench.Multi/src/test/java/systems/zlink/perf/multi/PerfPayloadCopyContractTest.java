package systems.zlink.perf.multi;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.perf.PerfUtil;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
    void singleRejectsInvalidAndPreWindowSendStamps() {
        var config = PerfUtil.parseSingleArgs(new String[] {"DEALER_ROUTER_REQREP", "tcp", "64"});
        var metrics = new PerfUtil.Metrics(config);
        try (var payload = PerfUtil.payloadTemplate(MESSAGE_SIZE)) {
            for (long stamp : new long[]{0, 9, 21}) {
                PerfUtil.writePayload(payload, MESSAGE_SIZE, PHASE, stamp);
                assertFalse(PerfUtil.recordActiveLatency(metrics, payload, MESSAGE_SIZE, 10L, 20L));
            }
            assertEquals(0, metrics.eventCount());
            PerfUtil.writePayload(payload, MESSAGE_SIZE, PHASE, 10L);
            assertTrue(PerfUtil.recordActiveLatency(metrics, payload, MESSAGE_SIZE, 10L, 20L));
            assertEquals(1, metrics.eventCount());
        }
    }

    @Test
    void malformedMeasurementFramesAreExcludedAndValidFramesAreCounted() {
        var config = PerfUtil.parseSingleArgs(new String[] {"PAIR", "inproc", "64", "--duration", "1"});
        var metrics = new PerfUtil.Metrics(config);
        byte[] prepared = PerfUtil.preparePayloadBuffer(MESSAGE_SIZE);
        byte active = PerfUtil.PHASE_ACTIVE;
        try (Message valid = PerfUtil.payload(prepared, MESSAGE_SIZE, active, 9L, 10L);
             Message badHeader = PerfUtil.payload(prepared, MESSAGE_SIZE, active, 2L, 10L);
             Message shortPayload = new Message(MESSAGE_SIZE - 1);
             Message empty = PerfUtil.measurementTail();
             Message nonEmpty = new Message(1)) {
            badHeader.writeIntLe(0, 0);
            List<Message> wrongPartCount = PerfUtil.measurementPartCount() == 2
                ? List.of(valid) : List.of(valid, empty);
            assertFalse(recordMeasurement(metrics, wrongPartCount));
            if (PerfUtil.measurementPartCount() == 2) {
                assertFalse(recordMeasurement(metrics, List.of(valid, nonEmpty)));
            }
            assertFalse(recordMeasurement(metrics, measurementParts(shortPayload, empty)));
            assertFalse(recordMeasurement(metrics, measurementParts(badHeader, empty)));
            assertTrue(recordMeasurement(metrics, measurementParts(valid, empty)));
            String result = metrics.finishSingle(config).toLine("current");
            assertTrue(result.lines().anyMatch(
                line -> line.equals("RESULT,current,PAIR,inproc,64,throughput,1.000")), result);
        }
    }

    private static List<Message> measurementParts(Message payload, Message empty) {
        return PerfUtil.measurementPartCount() == 2 ? List.of(payload, empty) : List.of(payload);
    }

    private static boolean recordMeasurement(PerfUtil.Metrics metrics, List<Message> parts) {
        return PerfUtil.recordActiveLatency(metrics, PerfUtil.measurementPayload(parts),
            MESSAGE_SIZE, 10L, 20L);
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
