package systems.zlink.stream.connector;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

final class ZLinkStreamWireProtocol {
    static final int FORMAT_MARKER = 0xF2;
    static final int FRAME_PREFIX_BYTES = Short.BYTES + Integer.BYTES;
    static final int MAX_UNSIGNED_BYTE = (1 << Byte.SIZE) - 1;
    static final int MAX_UNSIGNED_SHORT = (1 << Short.SIZE) - 1;
    private static final int FIXED_HEADER_BYTES = 4 * Byte.BYTES;
    private static final int MIN_HEADER_BYTES = FIXED_HEADER_BYTES + Byte.BYTES;
    private static final int FLOW_ID_TEXT_BYTES = 36;
    private static final int FLOW_FIELDS_BYTES = FLOW_ID_TEXT_BYTES + Byte.BYTES;
    static final int CODEC_RAW = 0;
    static final int CODEC_JSON = 1;
    static final int CODEC_MESSAGE_PACK = 2;
    static final int CODEC_PROTOBUF = 3;

    static final int KIND_SEND = 1;
    static final int KIND_REQUEST = 2;
    static final int KIND_RESPONSE = 3;
    static final int KIND_ERROR = 4;
    static final int KIND_CONTROL = 5;

    /** Wire kind of an unreliable one-way packet (spec 4.2); a decoded header carries KIND_SEND. */
    static final int KIND_UNRELIABLE = 6;

    static final int FLAG_HAS_REQUEST_SEQ = 0x01;
    static final int FLAG_HAS_METADATA = 0x02;
    static final int FLAG_PAYLOAD_COMPRESSED = 0x04;
    static final int FLAG_HAS_CORRELATION_ID = 0x08;
    static final int FLAG_HAS_FLOW_ID = 0x10;
    static final int FLAG_HAS_ACTOR_SLOT = 0x20;

    private static final int KNOWN_FLAGS =
            FLAG_HAS_REQUEST_SEQ
                    | FLAG_HAS_METADATA
                    | FLAG_PAYLOAD_COMPRESSED
                    | FLAG_HAS_CORRELATION_ID
                    | FLAG_HAS_FLOW_ID
                    | FLAG_HAS_ACTOR_SLOT;
    static final int MAX_PACKET_NAME_BYTES = MAX_UNSIGNED_BYTE;
    private static final int MAX_METADATA_BYTES = 1024;
    private static final int UNRELIABLE_FIXED_BYTES = 3;
    // Connector spec §4.7 counts the encoded header and payload, excluding the frame prefix.
    static final int MAX_UNRELIABLE_BODY = 890;

    private ZLinkStreamWireProtocol() {}

    static byte[] encodeHeader(Header header) {
        String wireName = isReply(header.kind()) ? "" : header.name();
        byte[] name = validateHeader(header, wireName);
        Unreliable unreliable = header.unreliable();
        byte[] metadata =
                header.metadata().isEmpty() ? new byte[0] : encodeMetadata(header.metadata());
        boolean hasCorrelationId =
                header.correlationId() != null && !header.correlationId().isEmpty();
        byte[] correlation =
                hasCorrelationId
                        ? header.correlationId().getBytes(StandardCharsets.UTF_8)
                        : new byte[0];
        if (correlation.length > MAX_UNSIGNED_BYTE) {
            throw new IllegalArgumentException("correlation id is too long");
        }
        int flags = header.flags();
        flags =
                header.requestSeq() == null
                        ? flags & ~FLAG_HAS_REQUEST_SEQ
                        : flags | FLAG_HAS_REQUEST_SEQ;
        flags =
                header.metadata().isEmpty()
                        ? flags & ~FLAG_HAS_METADATA
                        : flags | FLAG_HAS_METADATA;
        flags =
                hasCorrelationId
                        ? flags | FLAG_HAS_CORRELATION_ID
                        : flags & ~FLAG_HAS_CORRELATION_ID;
        boolean hasFlow = header.flowId() != null;
        flags = hasFlow ? flags | FLAG_HAS_FLOW_ID : flags & ~FLAG_HAS_FLOW_ID;
        boolean hasActorSlot = header.actorSlot() != null;
        flags = hasActorSlot ? flags | FLAG_HAS_ACTOR_SLOT : flags & ~FLAG_HAS_ACTOR_SLOT;

        int size =
                FIXED_HEADER_BYTES
                        + (unreliable == null ? 0 : UNRELIABLE_FIXED_BYTES)
                        + (header.requestSeq() == null ? 0 : Long.BYTES)
                        + Byte.BYTES
                        + name.length
                        + (metadata.length == 0 ? 0 : Short.BYTES + metadata.length)
                        + (hasCorrelationId ? Byte.BYTES + correlation.length : 0)
                        + (hasFlow ? FLOW_FIELDS_BYTES : 0)
                        + (hasActorSlot ? Short.BYTES : 0);
        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put((byte) FORMAT_MARKER);
        buffer.put((byte) (unreliable == null ? header.kind() : KIND_UNRELIABLE));
        buffer.put((byte) header.codec());
        buffer.put((byte) flags);
        if (unreliable != null) {
            buffer.put((byte) unreliable.channel());
            buffer.putShort((short) unreliable.bindingGeneration());
        }
        if (header.requestSeq() != null) {
            buffer.putLong(header.requestSeq());
        }
        buffer.put((byte) name.length);
        buffer.put(name);
        if (metadata.length > 0) {
            buffer.putShort((short) metadata.length);
            buffer.put(metadata);
        }
        if (hasCorrelationId) {
            buffer.put((byte) correlation.length);
            buffer.put(correlation);
        }
        if (hasFlow) {
            buffer.put(header.flowId().getBytes(StandardCharsets.US_ASCII));
            buffer.put((byte) header.flowOrigin());
        }
        if (hasActorSlot) {
            buffer.putShort((short) header.actorSlot().intValue());
        }
        return buffer.array();
    }

    static Header decodeHeader(byte[] header) {
        if (header.length < MIN_HEADER_BYTES) {
            throw new IllegalArgumentException("stream header is too short");
        }
        ByteBuffer buffer = ByteBuffer.wrap(header);
        if (Byte.toUnsignedInt(buffer.get()) != FORMAT_MARKER) {
            throw new IllegalArgumentException(
                    "stream header format marker is missing or unsupported");
        }
        int kind = Byte.toUnsignedInt(buffer.get());
        int codec = Byte.toUnsignedInt(buffer.get());
        int flags = Byte.toUnsignedInt(buffer.get());
        Unreliable unreliable = null;
        if (kind == KIND_UNRELIABLE) {
            requireRemaining(buffer, UNRELIABLE_FIXED_BYTES, "unreliable fields");
            unreliable =
                    new Unreliable(
                            Byte.toUnsignedInt(buffer.get()),
                            Short.toUnsignedInt(buffer.getShort()));
            // The rest is a Send header (spec 4.2); the packet goes to the Send handler.
            kind = KIND_SEND;
        }
        Long requestSeq = null;
        if ((flags & FLAG_HAS_REQUEST_SEQ) != 0) {
            requireRemaining(buffer, Long.BYTES, "request sequence");
            requestSeq = buffer.getLong();
            if (requestSeq == 0) {
                throw new IllegalArgumentException("request sequence must not be zero");
            }
        }
        requireRemaining(buffer, Byte.BYTES, "packet name length");
        int nameLength = Byte.toUnsignedInt(buffer.get());
        requireRemaining(buffer, nameLength, "packet name");
        byte[] nameBytes = new byte[nameLength];
        buffer.get(nameBytes);
        Map<String, String> metadata = Map.of();
        if ((flags & FLAG_HAS_METADATA) != 0) {
            requireRemaining(buffer, Short.BYTES, "metadata length");
            int metadataLength = Short.toUnsignedInt(buffer.getShort());
            requireRemaining(buffer, metadataLength, "metadata");
            byte[] metadataBytes = new byte[metadataLength];
            buffer.get(metadataBytes);
            metadata = decodeMetadata(metadataBytes);
        }
        String correlationId = null;
        if ((flags & FLAG_HAS_CORRELATION_ID) != 0) {
            requireRemaining(buffer, Byte.BYTES, "correlation id length");
            int correlationLength = Byte.toUnsignedInt(buffer.get());
            if (correlationLength == 0) {
                throw new IllegalArgumentException("correlation id is invalid");
            }
            requireRemaining(buffer, correlationLength, "correlation id");
            byte[] correlationBytes = new byte[correlationLength];
            buffer.get(correlationBytes);
            correlationId = new String(correlationBytes, StandardCharsets.UTF_8);
        }
        if ((flags & FLAG_HAS_FLOW_ID) != 0) {
            requireRemaining(buffer, FLOW_FIELDS_BYTES, "flow fields");
            buffer.position(buffer.position() + FLOW_FIELDS_BYTES);
        }
        Integer actorSlot = null;
        if ((flags & FLAG_HAS_ACTOR_SLOT) != 0) {
            requireRemaining(buffer, Short.BYTES, "actor slot");
            actorSlot = Short.toUnsignedInt(buffer.getShort());
            if (actorSlot == 0) {
                throw new IllegalArgumentException("actor slot must not be zero");
            }
        }
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("stream header contains trailing bytes");
        }
        Header decoded =
                new Header(
                        kind,
                        codec,
                        flags,
                        requestSeq,
                        new String(nameBytes, StandardCharsets.UTF_8),
                        metadata,
                        correlationId,
                        null,
                        0,
                        actorSlot,
                        unreliable);
        validateHeader(decoded, decoded.name());
        return decoded;
    }

    static byte[] encodeFrame(byte[] header, byte[] payload) {
        if (header.length > MAX_UNSIGNED_SHORT) {
            throw new IllegalArgumentException("header exceeds u16 header_size");
        }
        long frameLength = (long) FRAME_PREFIX_BYTES + header.length + payload.length;
        if (frameLength > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("frame exceeds the range of Java buffers");
        }
        ByteBuffer buffer = ByteBuffer.allocate((int) frameLength);
        buffer.putShort((short) header.length);
        buffer.putInt(payload.length);
        buffer.put(header);
        buffer.put(payload);
        return buffer.array();
    }

    static Frame decodeFrame(byte[] frame) {
        if (frame.length < FRAME_PREFIX_BYTES) {
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.FRAME_DECODE_FAILED, "frame prefix is incomplete");
        }
        ByteBuffer buffer = ByteBuffer.wrap(frame);
        int headerLength = Short.toUnsignedInt(buffer.getShort());
        int payloadLength = buffer.getInt();
        int bodyLength = checkedBodyLength(headerLength, payloadLength);
        if (frame.length != (long) FRAME_PREFIX_BYTES + bodyLength) {
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.FRAME_DECODE_FAILED, "frame length does not match prefix");
        }
        byte[] header = new byte[headerLength];
        byte[] payload = new byte[payloadLength];
        buffer.get(header);
        buffer.get(payload);
        return new Frame(header, payload);
    }

    /** Validates that the unsigned wire lengths fit in Java's indexed buffers. */
    static int checkedBodyLength(int headerLength, int payloadLength) {
        long bodyLength = headerLength + Integer.toUnsignedLong(payloadLength);
        if (bodyLength > Integer.MAX_VALUE) {
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.FRAME_DECODE_FAILED,
                    "frame body length exceeds the range of Java buffers");
        }
        return (int) bodyLength;
    }

    private static byte[] encodeMetadata(Map<String, String> metadata) {
        if (metadata.size() > MAX_UNSIGNED_BYTE) {
            throw new IllegalArgumentException(
                    "metadata entry count must not exceed " + MAX_UNSIGNED_BYTE);
        }
        int size = Byte.BYTES;
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            byte[] key = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] value = entry.getValue().getBytes(StandardCharsets.UTF_8);
            if (key.length == 0 || key.length > MAX_UNSIGNED_BYTE) {
                throw new IllegalArgumentException("metadata key length is invalid");
            }
            if (value.length > MAX_UNSIGNED_SHORT) {
                throw new IllegalArgumentException("metadata value is too large");
            }
            size += Byte.BYTES + key.length + Short.BYTES + value.length;
            if (size > MAX_METADATA_BYTES) {
                throw new IllegalArgumentException(
                        "metadata must not exceed " + MAX_METADATA_BYTES + " bytes");
            }
        }
        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put((byte) metadata.size());
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            byte[] key = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] value = entry.getValue().getBytes(StandardCharsets.UTF_8);
            buffer.put((byte) key.length);
            buffer.put(key);
            buffer.putShort((short) value.length);
            buffer.put(value);
        }
        return buffer.array();
    }

    private static Map<String, String> decodeMetadata(byte[] metadata) {
        if (metadata.length == 0) {
            throw new IllegalArgumentException("metadata payload is empty");
        }
        ByteBuffer buffer = ByteBuffer.wrap(metadata);
        int count = Byte.toUnsignedInt(buffer.get());
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            requireRemaining(buffer, Byte.BYTES, "metadata key length");
            int keyLength = Byte.toUnsignedInt(buffer.get());
            if (keyLength == 0) {
                throw new IllegalArgumentException("metadata key is invalid");
            }
            requireRemaining(buffer, keyLength, "metadata key");
            byte[] keyBytes = new byte[keyLength];
            buffer.get(keyBytes);
            requireRemaining(buffer, Short.BYTES, "metadata value length");
            int valueLength = Short.toUnsignedInt(buffer.getShort());
            requireRemaining(buffer, valueLength, "metadata value");
            byte[] valueBytes = new byte[valueLength];
            buffer.get(valueBytes);
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            if (values.containsKey(key)) {
                throw new IllegalArgumentException("duplicate metadata key");
            }
            values.put(key, new String(valueBytes, StandardCharsets.UTF_8));
        }
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("metadata contains trailing bytes");
        }
        return Collections.unmodifiableMap(values);
    }

    static byte[] validatePacketName(String packetName) {
        if (packetName == null || isWhiteSpaceOnly(packetName)) {
            throw new IllegalArgumentException("packetName is required");
        }
        byte[] name = packetName.getBytes(StandardCharsets.UTF_8);
        if (name.length > MAX_PACKET_NAME_BYTES) {
            throw new IllegalArgumentException("packetName must not exceed 255 UTF-8 bytes");
        }
        return name;
    }

    // Spec 32 §4: Unicode White_Space defines the packet-name rejection set.
    private static boolean isWhiteSpaceOnly(String name) {
        for (int index = 0; index < name.length(); index++) {
            switch (name.charAt(index)) {
                case '\u0009',
                '\n',
                '\u000B',
                '\u000C',
                '\r',
                '\u0020',
                '\u0085',
                '\u00A0',
                '\u1680',
                '\u2000',
                '\u2001',
                '\u2002',
                '\u2003',
                '\u2004',
                '\u2005',
                '\u2006',
                '\u2007',
                '\u2008',
                '\u2009',
                '\u200A',
                '\u2028',
                '\u2029',
                '\u202F',
                '\u205F',
                '\u3000':
                    break;
                default:
                    return false;
            }
        }
        return true;
    }

    private static byte[] validateHeader(Header header, String packetName) {
        validateEnum(header.kind(), header.codec(), header.flags());
        validateUnreliable(header);
        byte[] name =
                isReply(header.kind())
                        ? packetName.getBytes(StandardCharsets.UTF_8)
                        : validatePacketName(packetName);
        if (isReply(header.kind()) && name.length != 0) {
            throw new IllegalArgumentException("packet name is invalid");
        }
        boolean hasRequestSeq =
                header.requestSeq() != null || (header.flags() & FLAG_HAS_REQUEST_SEQ) != 0;
        boolean hasMetadata =
                !header.metadata().isEmpty() || (header.flags() & FLAG_HAS_METADATA) != 0;
        if (header.kind() == KIND_SEND && hasRequestSeq) {
            throw new IllegalArgumentException("send packet must not contain a request sequence");
        }
        if ((header.kind() == KIND_REQUEST || header.kind() == KIND_RESPONSE) && !hasRequestSeq) {
            throw new IllegalArgumentException(
                    "request and response packets must contain a request sequence");
        }
        if (header.kind() == KIND_ERROR && header.codec() != CODEC_JSON) {
            throw new IllegalArgumentException("error packet must use the JSON codec");
        }
        boolean hasCorrelationId =
                header.correlationId() != null && !header.correlationId().isEmpty();
        boolean hasFlow = header.flowId() != null;
        if (hasFlow) {
            // Wire encoder retains the structural field for protocol tests.
        } else if (header.flowOrigin() != 0) {
            throw new IllegalArgumentException("flow id and origin must be present together");
        }
        boolean hasActorSlot = header.actorSlot() != null;
        if (hasActorSlot && (header.actorSlot() <= 0 || header.actorSlot() > MAX_UNSIGNED_SHORT)) {
            throw new IllegalArgumentException("actor slot is invalid");
        }
        if (header.kind() == KIND_CONTROL
                && (header.flags() != 0
                        || hasRequestSeq
                        || hasMetadata
                        || hasCorrelationId
                        || hasFlow
                        || hasActorSlot
                        || header.codec() != CODEC_RAW)) {
            throw new IllegalArgumentException(
                    "control packet must use raw codec and must not contain flags");
        }
        return name;
    }

    /** Spec 4.3 and 4.5: no request seq or compression; a slot and a generation come together. */
    private static void validateUnreliable(Header header) {
        if (header.unreliable() == null) {
            return;
        }
        Unreliable unreliable = header.unreliable();
        if (header.kind() != KIND_SEND
                || !isUnreliableChannel(unreliable.channel())
                || unreliable.bindingGeneration() < 0
                || unreliable.bindingGeneration() > MAX_UNSIGNED_SHORT
                || (header.flags() & FLAG_PAYLOAD_COMPRESSED) != 0
                || (header.actorSlot() != null) != (header.unreliable().bindingGeneration() != 0)) {
            throw new IllegalArgumentException("unreliable packet header is invalid");
        }
    }

    static int validateUnreliableChannel(int channel) {
        if (!isUnreliableChannel(channel)) {
            throw ZLinkStreamException.validationFailed("unreliable channel must be in 0..255");
        }
        return channel;
    }

    private static boolean isUnreliableChannel(int channel) {
        return channel >= 0 && channel <= MAX_UNSIGNED_BYTE;
    }

    private static boolean isReply(int kind) {
        return kind == KIND_RESPONSE || kind == KIND_ERROR;
    }

    private static void validateEnum(int kind, int codec, int flags) {
        if (kind < KIND_SEND || kind > KIND_CONTROL) {
            throw new IllegalArgumentException("unknown stream message kind");
        }
        if (codec < CODEC_RAW || codec > CODEC_PROTOBUF) {
            throw new IllegalArgumentException("unknown stream codec");
        }
        if ((flags & ~KNOWN_FLAGS) != 0) {
            throw new IllegalArgumentException("unknown stream header flag");
        }
    }

    private static void requireRemaining(ByteBuffer buffer, int needed, String name) {
        if (buffer.remaining() < needed) {
            throw new IllegalArgumentException(name + " is incomplete");
        }
    }

    /** Channel and binding generation of a kind 6 packet. */
    record Unreliable(int channel, int bindingGeneration) {}

    record Header(
            int kind,
            int codec,
            int flags,
            Long requestSeq,
            String name,
            Map<String, String> metadata,
            String correlationId,
            String flowId,
            int flowOrigin,
            Integer actorSlot,
            Unreliable unreliable) {
        Header {
            metadata = Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
        }

        Header(
                int kind,
                int codec,
                int flags,
                Long requestSeq,
                String name,
                Map<String, String> metadata,
                String correlationId,
                String flowId,
                int flowOrigin,
                Integer actorSlot) {
            this(
                    kind,
                    codec,
                    flags,
                    requestSeq,
                    name,
                    metadata,
                    correlationId,
                    flowId,
                    flowOrigin,
                    actorSlot,
                    null);
        }

        Header(
                int kind,
                int codec,
                int flags,
                Long requestSeq,
                String name,
                Map<String, String> metadata,
                String correlationId) {
            this(kind, codec, flags, requestSeq, name, metadata, correlationId, null, 0);
        }

        Header(
                int kind,
                int codec,
                int flags,
                Long requestSeq,
                String name,
                Map<String, String> metadata,
                String correlationId,
                String flowId,
                int flowOrigin) {
            this(
                    kind,
                    codec,
                    flags,
                    requestSeq,
                    name,
                    metadata,
                    correlationId,
                    flowId,
                    flowOrigin,
                    null,
                    null);
        }
    }

    record Frame(byte[] header, byte[] payload) {
        Frame {
            header = Arrays.copyOf(header, header.length);
            payload = Arrays.copyOf(payload, payload.length);
        }

        @Override
        public byte[] header() {
            return Arrays.copyOf(header, header.length);
        }

        @Override
        public byte[] payload() {
            return Arrays.copyOf(payload, payload.length);
        }
    }
}
