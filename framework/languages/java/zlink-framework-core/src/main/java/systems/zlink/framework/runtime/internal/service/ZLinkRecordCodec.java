/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.MessageLite;

import systems.zlink.contracts.messaging.Message;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.function.Consumer;

/** Physical envelope shared by ServiceRecord and ChannelHeader. */
public final class ZLinkRecordCodec {
    public static final int SERVICE = 1;
    public static final int CHANNEL = 2;
    public static final int PREFIX_BYTES = 1 + Integer.BYTES;

    private ZLinkRecordCodec() {}

    /** The caller retains the message owner for as long as either range is in use. */
    public record Ranges(int kind, ByteBuffer head, ByteBuffer payload) {
        public byte[] copyPayload() {
            ByteBuffer view = payload.duplicate();
            byte[] copy = new byte[view.remaining()];
            view.get(copy);
            return copy;
        }

        public Ranges requireKind(int expected) {
            if (kind != expected) throw invalid("unexpected record kind " + kind);
            return this;
        }
    }

    public static Ranges messages(List<Message> parts) {
        checkPartCount(parts.size());
        return decode(ZLinkFrameworkMultipartView.buffer(parts, 0));
    }

    public static Ranges bytes(List<byte[]> parts) {
        checkPartCount(parts.size());
        return decode(ByteBuffer.wrap(parts.getFirst()));
    }

    private static void checkPartCount(int count) {
        if (count != 1) throw invalid("record must contain exactly one Core part");
    }

    /** Reads only the 1-byte physical record kind without allocating slices or parsing headers. */
    public static int peekKind(ByteBuffer record) {
        if (record == null || !record.hasRemaining()) {
            return -1;
        }
        return Byte.toUnsignedInt(record.get(record.position()));
    }

    public static Ranges decode(ByteBuffer record) {
        int base = record.position();
        int remaining = record.remaining();
        if (remaining < PREFIX_BYTES) throw invalid("record prefix is truncated");
        int kind = Byte.toUnsignedInt(record.get(base));
        if (kind != SERVICE && kind != CHANNEL) throw invalid("unknown record kind " + kind);
        int headBytes = readBigEndianInt(record, base + 1);
        if (headBytes < 0 || headBytes > remaining - PREFIX_BYTES) {
            throw invalid("record head length exceeds the part");
        }
        int headOffset = base + PREFIX_BYTES;
        int payloadOffset = headOffset + headBytes;
        int payloadBytes = remaining - PREFIX_BYTES - headBytes;
        boolean readOnly = record.isReadOnly();
        ByteBuffer head = record.slice(headOffset, headBytes);
        ByteBuffer payload = record.slice(payloadOffset, payloadBytes);
        if (!readOnly) {
            head = head.asReadOnlyBuffer();
            payload = payload.asReadOnlyBuffer();
        }
        return new Ranges(kind, head, payload);
    }

    private static int readBigEndianInt(ByteBuffer buffer, int offset) {
        return ((buffer.get(offset) & 0xFF) << 24)
                | ((buffer.get(offset + 1) & 0xFF) << 16)
                | ((buffer.get(offset + 2) & 0xFF) << 8)
                | (buffer.get(offset + 3) & 0xFF);
    }

    public static byte[] serviceBytes(MessageLite head, ByteBuffer payload) {
        return serviceBytes(head, payload.remaining(), target -> target.put(payload.duplicate()));
    }

    static byte[] serviceBytes(MessageLite head, int payloadBytes, Consumer<ByteBuffer> payload) {
        int headBytes = head.getSerializedSize();
        ByteBuffer target = ByteBuffer.allocate(recordSize(headBytes, payloadBytes));
        write(target, SERVICE, headBytes, buffer -> writeProto(buffer, head), payload);
        return target.array();
    }

    public static Message serviceMessage(
            MessageLite head, int payloadBytes, Consumer<ByteBuffer> payload) {
        return message(
                SERVICE,
                head.getSerializedSize(),
                buffer -> writeProto(buffer, head),
                payloadBytes,
                payload);
    }

    public static List<Message> channelMessage(List<Message> logicalParts) {
        return List.of(channelRecordMessage(logicalParts));
    }

    public static Message channelRecordMessage(List<Message> logicalParts) {
        try {
            return message(
                    CHANNEL,
                    ZLinkFrameworkMultipartView.partSize(logicalParts, 0),
                    target -> ZLinkFrameworkMultipartView.writePart(logicalParts, 0, target),
                    ZLinkFrameworkMultipartView.partSize(logicalParts, 1),
                    target -> ZLinkFrameworkMultipartView.writePart(logicalParts, 1, target));
        } finally {
            ZLinkFrameworkMultipartView.closeAll(logicalParts);
        }
    }

    /** Writes a pre-serialized record header using two caller-supplied inputs without capturing. */
    @FunctionalInterface
    public interface HeaderWriter<A, B> {
        void write(A first, B second, int headBytes, ByteBuffer target);
    }

    /** Writes a single-part CHANNEL record directly from header writer and single-part payload. */
    public static <A, B> Message channelRecordMessage(
            int headBytes,
            A first,
            B second,
            HeaderWriter<A, B> headWriter,
            ZLinkFrameworkMultipartView payload) {
        Message result = null;
        boolean handedOff = false;
        boolean payloadClosed = false;
        try {
            int payloadBytes = ZLinkFrameworkMultipartView.partSize(payload, 0);
            result = Message.allocate(recordSize(headBytes, payloadBytes));
            ByteBuffer target = writePrefix(result.mutableDataBuffer(), CHANNEL, headBytes);
            headWriter.write(first, second, headBytes, target);
            ZLinkFrameworkMultipartView.writePart(payload, 0, target);
            payloadClosed = true;
            payload.close();
            handedOff = true;
            return result;
        } catch (RuntimeException | Error failure) {
            if (!payloadClosed) {
                try {
                    payload.close();
                } catch (RuntimeException | Error closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            throw failure;
        } finally {
            if (!handedOff && result != null) result.close();
        }
    }

    public static Message message(
            int kind,
            int headBytes,
            Consumer<ByteBuffer> head,
            int payloadBytes,
            Consumer<ByteBuffer> payload) {
        Message result = Message.allocate(recordSize(headBytes, payloadBytes));
        try {
            write(result.mutableDataBuffer(), kind, headBytes, head, payload);
            return result;
        } catch (RuntimeException | Error failure) {
            result.close();
            throw failure;
        }
    }

    private static int recordSize(int headBytes, int payloadBytes) {
        return Math.addExact(Math.addExact(PREFIX_BYTES, headBytes), payloadBytes);
    }

    private static void write(
            ByteBuffer target,
            int kind,
            int headBytes,
            Consumer<ByteBuffer> head,
            Consumer<ByteBuffer> payload) {
        writePrefix(target, kind, headBytes);
        head.accept(target);
        payload.accept(target);
    }

    private static ByteBuffer writePrefix(ByteBuffer target, int kind, int headBytes) {
        return target.order(ByteOrder.BIG_ENDIAN).put((byte) kind).putInt(headBytes);
    }

    private static void writeProto(ByteBuffer target, MessageLite head) {
        try {
            var output = CodedOutputStream.newInstance(target);
            head.writeTo(output);
            output.flush();
        } catch (IOException failure) {
            throw invalid("record head could not be encoded: " + failure.getMessage());
        }
    }

    private static ZLinkServiceWireException invalid(String message) {
        return new ZLinkServiceWireException(message);
    }
}
