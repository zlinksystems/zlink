package systems.zlink.framework.runtime.streams;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.ByteBuffer;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;

public final class ZLinkStreamFrameCodec {
    private static final int PREFIX_BYTES = Short.BYTES + Integer.BYTES;

    private ZLinkStreamFrameCodec() {}

    public static byte[] encode(ZLinkStreamHeader header, byte[] body) {
        return encode(ZLinkStreamHeaderCodec.encode(header), body);
    }

    public static byte[] encode(byte[] header, byte[] body) {
        if (header == null) {
            throw new IllegalArgumentException("header is required");
        }
        if (body == null) {
            throw new IllegalArgumentException("body is required");
        }
        ByteBuffer frame = ByteBuffer.allocate(frameSize(header.length, body.length));
        writePrefix(frame, header.length, body.length);
        frame.put(header).put(body);
        return frame.array();
    }

    public static Message encode(byte[] header, ByteBuffer body) {
        int bodyLength = body.remaining();
        Message frame = Message.allocate(frameSize(header.length, bodyLength));
        try {
            ByteBuffer output = frame.mutableDataBuffer();
            writePrefix(output, header.length, bodyLength);
            output.put(header).put(body);
            return frame;
        } catch (RuntimeException | Error failure) {
            frame.close();
            throw failure;
        }
    }

    private static int frameSize(int headerLength, int bodyLength) {
        if (headerLength > 0xffff) {
            throw new IllegalArgumentException("stream header exceeds u16 header size");
        }
        return Math.addExact(PREFIX_BYTES + headerLength, bodyLength);
    }

    private static void writePrefix(ByteBuffer output, int headerLength, int bodyLength) {
        output.putShort((short) headerLength).putInt(bodyLength);
    }

    public static Optional<DecodedFrame> tryDecode(byte[] frame) {
        if (frame == null || frame.length < PREFIX_BYTES) {
            return Optional.empty();
        }
        ByteBuffer buffer = ByteBuffer.wrap(frame);
        int headerSize = headerLength(buffer);
        if (headerSize < 0) {
            return Optional.empty();
        }
        buffer.position(PREFIX_BYTES);
        byte[] header = new byte[headerSize];
        buffer.get(header);
        byte[] body = new byte[buffer.remaining()];
        buffer.get(body);
        return Optional.of(new DecodedFrame(header, body));
    }

    private static int headerLength(ByteBuffer frame) {
        if (frame.remaining() < PREFIX_BYTES) {
            return -1;
        }
        int start = frame.position();
        int header = Short.toUnsignedInt(frame.getShort(start));
        int body = frame.getInt(start + Short.BYTES);
        return body >= 0 && body == frame.remaining() - PREFIX_BYTES - header ? header : -1;
    }

    public static ByteBuffer packetBody(ByteBuffer frame) {
        return frame.slice(PREFIX_BYTES, frame.remaining() - PREFIX_BYTES);
    }

    public static int requireHeaderLength(ByteBuffer frame) {
        int headerLength = headerLength(frame);
        if (headerLength < 0) {
            throw new IllegalArgumentException("bound Actor push is not a STREAM frame");
        }
        return headerLength;
    }

    public static boolean payloadCompressed(ByteBuffer frame) {
        int headerLength = requireHeaderLength(frame);
        byte[] header = new byte[headerLength];
        frame.slice(PREFIX_BYTES, headerLength).get(header);
        return ZLinkStreamHeaderCodec.decodeOrPlain(header)
                .flags()
                .contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED);
    }

    public static Message withActorSlot(ByteBuffer frame, int slot) {
        return withActorSlot(frame, slot, null);
    }

    /**
     * Binds the frame to an actor slot. With {@code unreliable} the header becomes the kind 6
     * header in the same pass.
     */
    public static Message withActorSlot(
            ByteBuffer frame, int slot, ZLinkStreamHeader.Unreliable unreliable) {
        int headerLength = requireHeaderLength(frame);
        ByteBuffer header = frame.slice(PREFIX_BYTES, headerLength);
        ByteBuffer payload =
                frame.slice(
                        PREFIX_BYTES + headerLength,
                        frame.remaining() - PREFIX_BYTES - headerLength);
        int slotOffset = ZLinkStreamHeaderCodec.actorSlotOffset(header, slot);
        int slottedLength =
                unreliable == null
                        ? slotOffset + Short.BYTES
                        : ZLinkStreamHeaderCodec.unreliableActorSlotLength(slotOffset);
        Message slotted = Message.allocate(frameSize(slottedLength, payload.remaining()));
        try {
            ByteBuffer output = slotted.mutableDataBuffer();
            writePrefix(output, slottedLength, payload.remaining());
            if (unreliable == null) {
                ZLinkStreamHeaderCodec.writeActorSlot(header, slotOffset, slot, output);
            } else {
                ZLinkStreamHeaderCodec.writeUnreliableActorSlot(
                        header,
                        slotOffset,
                        slot,
                        unreliable.channel(),
                        unreliable.bindingGeneration(),
                        output);
            }
            output.put(payload);
            return slotted;
        } catch (RuntimeException | Error failure) {
            slotted.close();
            throw failure;
        }
    }

    public static byte[] encode(
            ZLinkStreamMessageKind kind,
            ZLinkStreamCodec codec,
            Optional<Long> requestSeq,
            String packetName,
            byte[] body) {
        return encode(
                new ZLinkStreamHeader(
                        kind,
                        codec,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        requestSeq,
                        packetName,
                        Map.of()),
                body);
    }

    public record DecodedFrame(byte[] header, byte[] body) {
        public DecodedFrame {
            header = header == null ? null : header.clone();
            body = body == null ? null : body.clone();
        }

        @Override
        public byte[] header() {
            return header.clone();
        }

        @Override
        public byte[] body() {
            return body.clone();
        }
    }
}
