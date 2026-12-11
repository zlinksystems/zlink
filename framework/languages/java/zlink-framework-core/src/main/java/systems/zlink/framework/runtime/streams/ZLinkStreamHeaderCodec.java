package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

public final class ZLinkStreamHeaderCodec {
    private static final int MAX_METADATA_ENTRY_COUNT = 255;
    private static final int MAX_METADATA_KEY_BYTES = 255;
    private static final int MAX_METADATA_VALUE_BYTES = 65535;
    static final int FORMAT_MARKER = 0xF2;

    private static final int FLAGS_OFFSET = 3;
    private static final int ACTOR_SLOT_FLAG = ZLinkStreamHeaderFlag.HAS_ACTOR_SLOT.value();

    /** Wire kind byte of an unreliable one-way packet (spec 4.2); the model kind stays SEND. */
    private static final int UNRELIABLE_WIRE_KIND = 6;

    private static final int UNRELIABLE_FIXED_BYTES = 3;

    private ZLinkStreamHeaderCodec() {}

    static int actorSlotOffset(ByteBuffer header, int slot) {
        if (header.remaining() < 5
                || Byte.toUnsignedInt(header.get(0)) != FORMAT_MARKER
                || Byte.toUnsignedInt(header.get(1)) == ZLinkStreamMessageKind.CONTROL.value()) {
            throw new IllegalArgumentException("bound Actor push requires a STREAM data header");
        }
        if (slot <= 0 || slot > 0xffff) {
            throw new IllegalArgumentException("STREAM actor slot must be in 1..65535");
        }
        boolean hasSlot = (header.get(FLAGS_OFFSET) & ACTOR_SLOT_FLAG) != 0;
        int offset = hasSlot ? header.remaining() - Short.BYTES : header.remaining();
        if (offset < 5) {
            throw new IllegalArgumentException("STREAM header actor slot is incomplete");
        }
        return offset;
    }

    static void writeActorSlot(ByteBuffer header, int slotOffset, int slot, ByteBuffer output) {
        // The actor slot is the last field in the encoded STREAM header.
        int start = output.position();
        output.put(header.slice(0, slotOffset));
        output.put(start + FLAGS_OFFSET, (byte) (header.get(FLAGS_OFFSET) | ACTOR_SLOT_FLAG));
        output.putShort((short) slot);
    }

    /**
     * Length of the header {@link #writeUnreliableActorSlot} writes for a Send header whose actor
     * slot starts at {@code slotOffset}.
     */
    static int unreliableActorSlotLength(int slotOffset) {
        return slotOffset + Short.BYTES + UNRELIABLE_FIXED_BYTES;
    }

    /**
     * Writes a bound Actor's Send header as the kind 6 header for one session in a single pass: the
     * session's actor slot and the channel and binding generation go in together, so nothing is
     * decoded and encoded a second time (stream-connector spec 4.2, 5.1).
     */
    static void writeUnreliableActorSlot(
            ByteBuffer header,
            int slotOffset,
            int slot,
            int channel,
            int bindingGeneration,
            ByteBuffer output) {
        ZLinkStreamHeader.Unreliable fixed =
                new ZLinkStreamHeader.Unreliable(channel, bindingGeneration);
        if (Byte.toUnsignedInt(header.get(1)) != ZLinkStreamMessageKind.SEND.value()
                || (header.get(FLAGS_OFFSET) & ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED.value())
                        != 0
                || fixed.bindingGeneration() == 0) {
            throw new IllegalArgumentException(
                    "Only an uncompressed Send packet with a binding generation can be sent"
                            + " unreliably to an Actor slot.");
        }
        output.put(header.get(0));
        output.put((byte) UNRELIABLE_WIRE_KIND);
        output.put(header.get(2));
        output.put((byte) (header.get(FLAGS_OFFSET) | ACTOR_SLOT_FLAG));
        output.put((byte) fixed.channel());
        output.putShort((short) fixed.bindingGeneration());
        output.put(header.slice(FLAGS_OFFSET + 1, slotOffset - FLAGS_OFFSET - 1));
        output.putShort((short) slot);
    }

    /**
     * UDP carries only Send plus the Core unreliable prefix, so a kind 6 packet received on a UDP
     * connection is a decode error (stream-connector spec 5.1). The node runtime (packet with the
     * Core prefix) and the session (route known to be a datagram) both apply this one rule.
     */
    public static void rejectUnreliableOnDatagram(ZLinkStreamHeader header) {
        if (header.unreliable().isPresent()) {
            throw new IllegalArgumentException(
                    "An Unreliable packet received on a UDP connection is a decode error.");
        }
    }

    public static ZLinkStreamHeader decodeOrPlain(byte[] bytes) {
        if (bytes.length < 5 || Byte.toUnsignedInt(bytes[0]) != FORMAT_MARKER) {
            throw new IllegalArgumentException(
                    "STREAM header format marker is missing or unsupported");
        }
        int kind = Byte.toUnsignedInt(bytes[1]);
        int codec = Byte.toUnsignedInt(bytes[2]);
        int flags = Byte.toUnsignedInt(bytes[3]);
        int offset = 4;
        boolean wireUnreliable = kind == UNRELIABLE_WIRE_KIND;
        Optional<ZLinkStreamHeader.Unreliable> unreliable = Optional.empty();
        if (wireUnreliable) {
            if (bytes.length - offset < UNRELIABLE_FIXED_BYTES) {
                throw new IllegalArgumentException("STREAM unreliable header is incomplete");
            }
            unreliable =
                    Optional.of(
                            new ZLinkStreamHeader.Unreliable(
                                    Byte.toUnsignedInt(bytes[offset]),
                                    Short.toUnsignedInt(
                                            ByteBuffer.wrap(bytes, offset + 1, Short.BYTES)
                                                    .getShort())));
            offset += UNRELIABLE_FIXED_BYTES;
        }
        Optional<Long> requestSeq = Optional.empty();
        if ((flags & ZLinkStreamHeaderFlag.HAS_REQUEST_SEQUENCE.value()) != 0) {
            if (bytes.length - offset < Long.BYTES) {
                throw new IllegalArgumentException("STREAM header request sequence is incomplete");
            }
            long value = ByteBuffer.wrap(bytes, offset, Long.BYTES).getLong();
            if (value == 0) {
                throw new IllegalArgumentException("STREAM request sequence must not be zero");
            }
            requestSeq = Optional.of(value);
            offset += Long.BYTES;
        }
        if (bytes.length - offset < 1) {
            throw new IllegalArgumentException("STREAM header packet name length is missing");
        }
        int nameLength = Byte.toUnsignedInt(bytes[offset++]);
        boolean reply = isReply(kind);
        if ((reply && nameLength != 0)
                || (!reply && nameLength == 0)
                || bytes.length - offset < nameLength) {
            throw new IllegalArgumentException("STREAM header packet name is invalid");
        }
        String packetName = new String(bytes, offset, nameLength, StandardCharsets.UTF_8);
        offset += nameLength;
        Map<String, String> metadata = Map.of();
        if ((flags & ZLinkStreamHeaderFlag.HAS_METADATA.value()) != 0) {
            if (bytes.length - offset < 2) {
                throw new IllegalArgumentException("STREAM header metadata is incomplete");
            }
            int metadataLength = Short.toUnsignedInt(ByteBuffer.wrap(bytes, offset, 2).getShort());
            offset += 2;
            if (bytes.length - offset < metadataLength) {
                throw new IllegalArgumentException("STREAM header metadata is incomplete");
            }
            metadata = decodeMetadata(bytes, offset, metadataLength);
            offset += metadataLength;
        }
        Optional<String> correlationId = Optional.empty();
        if ((flags & ZLinkStreamHeaderFlag.HAS_CORRELATION_ID.value()) != 0) {
            if (bytes.length - offset < 1) {
                throw new IllegalArgumentException(
                        "STREAM header correlation id length is missing");
            }
            int corrLength = Byte.toUnsignedInt(bytes[offset++]);
            if (corrLength == 0 || bytes.length - offset < corrLength) {
                throw new IllegalArgumentException("STREAM header correlation id is invalid");
            }
            correlationId =
                    Optional.of(new String(bytes, offset, corrLength, StandardCharsets.UTF_8));
            offset += corrLength;
        }
        Optional<String> flowId = Optional.empty();
        Optional<ZLinkFlowOrigin> flowOrigin = Optional.empty();
        if ((flags & ZLinkStreamHeaderFlag.HAS_FLOW_ID.value()) != 0) {
            if (bytes.length - offset < ZLinkFlowContext.FLOW_ID_TEXT_LENGTH + 1) {
                throw new IllegalArgumentException("STREAM header flow fields are incomplete");
            }
            flowId =
                    Optional.of(
                            new String(
                                    bytes,
                                    offset,
                                    ZLinkFlowContext.FLOW_ID_TEXT_LENGTH,
                                    StandardCharsets.US_ASCII));
            offset += ZLinkFlowContext.FLOW_ID_TEXT_LENGTH;
            flowOrigin = Optional.of(decodeFlowOrigin(Byte.toUnsignedInt(bytes[offset++])));
        }
        Optional<Integer> actorSlot = Optional.empty();
        if ((flags & ACTOR_SLOT_FLAG) != 0) {
            if (bytes.length - offset < Short.BYTES) {
                throw new IllegalArgumentException("STREAM header actor slot is incomplete");
            }
            int value = Short.toUnsignedInt(ByteBuffer.wrap(bytes, offset, Short.BYTES).getShort());
            if (value == 0) {
                throw new IllegalArgumentException("STREAM actor slot must not be zero");
            }
            actorSlot = Optional.of(value);
            offset += Short.BYTES;
        }
        if (offset != bytes.length) {
            throw new IllegalArgumentException("STREAM header contains trailing bytes");
        }
        if (kind == ZLinkStreamMessageKind.CONTROL.value()
                && (flags != 0
                        || codec != ZLinkStreamCodec.RAW.value()
                        || requestSeq.isPresent()
                        || !metadata.isEmpty()
                        || correlationId.isPresent()
                        || flowId.isPresent()
                        || actorSlot.isPresent())) {
            throw new IllegalArgumentException(
                    "STREAM control packet must use raw codec and must not contain flags");
        }
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.fromValue(
                        wireUnreliable ? ZLinkStreamMessageKind.SEND.value() : kind),
                ZLinkStreamCodec.fromValue(codec),
                flagsFromValue(flags),
                requestSeq,
                packetName,
                metadata,
                correlationId,
                flowId,
                flowOrigin,
                actorSlot,
                unreliable);
    }

    public static byte[] encode(ZLinkStreamHeader header) {
        if (header == null) {
            throw new IllegalArgumentException("header is required");
        }
        ZLinkStreamHeader effective = header;
        ZLinkFlowContext.State current = ZLinkFlowContext.current();
        if (effective.flowId().isEmpty()
                && current != null
                && effective.kind() != ZLinkStreamMessageKind.CONTROL) {
            effective = effective.withFlow(current.flowId(), current.origin());
        }
        return encode(
                effective.unreliable().isPresent()
                        ? UNRELIABLE_WIRE_KIND
                        : effective.kind().value(),
                effective.codec().value(),
                effective.wireFlags(),
                effective.packetName(),
                effective.requestSequence(),
                effective.metadata(),
                effective.correlationId(),
                effective.flowId(),
                effective.flowOrigin(),
                effective.actorSlot(),
                effective.unreliable());
    }

    private static byte[] encode(
            int kind,
            int codec,
            int initialFlags,
            String packetName,
            Optional<Long> requestSeq,
            Map<String, String> metadata,
            Optional<String> correlationId,
            Optional<String> flowId,
            Optional<ZLinkFlowOrigin> flowOrigin,
            Optional<Integer> actorSlot,
            Optional<ZLinkStreamHeader.Unreliable> unreliable) {
        boolean reply = isReply(kind);
        if (!reply && (packetName == null || packetName.isBlank())) {
            throw new IllegalArgumentException("packetName is required");
        }
        byte[] name = reply ? new byte[0] : packetName.getBytes(StandardCharsets.UTF_8);
        byte[] metadataBytes = encodeMetadata(metadata);
        boolean hasMetadata = metadataBytes.length > 0;
        boolean hasCorrelationId =
                correlationId != null
                        && correlationId.isPresent()
                        && !correlationId.get().isEmpty();
        if (kind == ZLinkStreamMessageKind.CONTROL.value() && hasCorrelationId) {
            throw new IllegalArgumentException(
                    "STREAM control packet must not contain a correlation id");
        }
        boolean hasFlow = flowId != null && flowId.isPresent();
        if (hasFlow != (flowOrigin != null && flowOrigin.isPresent())) {
            throw new IllegalArgumentException(
                    "STREAM flow id and origin must be present together");
        }
        if (kind == ZLinkStreamMessageKind.CONTROL.value() && hasFlow) {
            throw new IllegalArgumentException(
                    "STREAM control packet must not contain flow fields");
        }
        boolean hasActorSlot = actorSlot != null && actorSlot.isPresent();
        if (kind == ZLinkStreamMessageKind.CONTROL.value() && hasActorSlot) {
            throw new IllegalArgumentException(
                    "STREAM control packet must not contain an actor slot");
        }
        byte[] correlationBytes =
                hasCorrelationId
                        ? correlationId.get().getBytes(StandardCharsets.UTF_8)
                        : new byte[0];
        if (correlationBytes.length > 255) {
            throw new IllegalArgumentException("STREAM correlation id is too long");
        }
        int flags =
                requestSeq.isPresent()
                        ? initialFlags | ZLinkStreamHeaderFlag.HAS_REQUEST_SEQUENCE.value()
                        : initialFlags & ~ZLinkStreamHeaderFlag.HAS_REQUEST_SEQUENCE.value();
        flags =
                hasMetadata
                        ? flags | ZLinkStreamHeaderFlag.HAS_METADATA.value()
                        : flags & ~ZLinkStreamHeaderFlag.HAS_METADATA.value();
        flags =
                hasCorrelationId
                        ? flags | ZLinkStreamHeaderFlag.HAS_CORRELATION_ID.value()
                        : flags & ~ZLinkStreamHeaderFlag.HAS_CORRELATION_ID.value();
        flags =
                hasFlow
                        ? flags | ZLinkStreamHeaderFlag.HAS_FLOW_ID.value()
                        : flags & ~ZLinkStreamHeaderFlag.HAS_FLOW_ID.value();
        flags = hasActorSlot ? flags | ACTOR_SLOT_FLAG : flags & ~ACTOR_SLOT_FLAG;
        ByteBuffer buffer =
                ByteBuffer.allocate(
                        4
                                + (requestSeq.isPresent() ? Long.BYTES : 0)
                                + 1
                                + name.length
                                + (hasMetadata ? 2 + metadataBytes.length : 0)
                                + (hasCorrelationId ? 1 + correlationBytes.length : 0)
                                + (hasFlow ? ZLinkFlowContext.FLOW_ID_TEXT_LENGTH + 1 : 0)
                                + (hasActorSlot ? Short.BYTES : 0)
                                + (unreliable.isPresent() ? UNRELIABLE_FIXED_BYTES : 0));
        buffer.put((byte) FORMAT_MARKER);
        buffer.put((byte) kind);
        buffer.put((byte) codec);
        buffer.put((byte) flags);
        unreliable.ifPresent(
                fixed -> {
                    buffer.put((byte) fixed.channel());
                    buffer.putShort((short) fixed.bindingGeneration());
                });
        requestSeq.ifPresent(
                value -> {
                    if (value == 0) {
                        throw new IllegalArgumentException(
                                "STREAM request sequence must not be zero");
                    }
                    buffer.putLong(value);
                });
        buffer.put((byte) name.length);
        buffer.put(name);
        if (hasMetadata) {
            buffer.putShort((short) metadataBytes.length);
            buffer.put(metadataBytes);
        }
        if (hasCorrelationId) {
            buffer.put((byte) correlationBytes.length);
            buffer.put(correlationBytes);
        }
        if (hasFlow) {
            buffer.put(flowId.get().getBytes(StandardCharsets.US_ASCII));
            buffer.put((byte) encodeFlowOrigin(flowOrigin.get()));
        }
        if (hasActorSlot) {
            int value = actorSlot.orElseThrow();
            if (value <= 0 || value > 0xffff) {
                throw new IllegalArgumentException("STREAM actor slot must be in 1..65535");
            }
            buffer.putShort((short) value);
        }
        return buffer.array();
    }

    private static boolean isReply(int kind) {
        return kind == ZLinkStreamMessageKind.RESPONSE.value()
                || kind == ZLinkStreamMessageKind.ERROR.value();
    }

    private static int encodeFlowOrigin(ZLinkFlowOrigin origin) {
        return switch (origin) {
            case INBOUND -> 1;
            case TIMER -> 2;
            case APPLICATION -> 3;
            case LIFECYCLE -> 4;
        };
    }

    private static ZLinkFlowOrigin decodeFlowOrigin(int value) {
        return switch (value) {
            case 1 -> ZLinkFlowOrigin.INBOUND;
            case 2 -> ZLinkFlowOrigin.TIMER;
            case 3 -> ZLinkFlowOrigin.APPLICATION;
            case 4 -> ZLinkFlowOrigin.LIFECYCLE;
            default -> throw new IllegalArgumentException("unknown flow origin: " + value);
        };
    }

    private static EnumSet<ZLinkStreamHeaderFlag> flagsFromValue(int value) {
        EnumSet<ZLinkStreamHeaderFlag> flags = EnumSet.noneOf(ZLinkStreamHeaderFlag.class);
        for (ZLinkStreamHeaderFlag flag : ZLinkStreamHeaderFlag.values()) {
            if ((value & flag.value()) != 0) {
                flags.add(flag);
                value &= ~flag.value();
            }
        }
        if (value != 0) {
            throw new IllegalArgumentException("STREAM header contains unknown flags");
        }
        return flags;
    }

    private static byte[] encodeMetadata(Map<String, String> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return new byte[0];
        }
        if (metadata.size() > MAX_METADATA_ENTRY_COUNT) {
            throw new IllegalArgumentException(
                    "STREAM metadata entry count must not exceed " + MAX_METADATA_ENTRY_COUNT);
        }
        int size = 1;
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            byte[] key = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] value = entry.getValue().getBytes(StandardCharsets.UTF_8);
            if (key.length == 0 || key.length > MAX_METADATA_KEY_BYTES) {
                throw new IllegalArgumentException("STREAM metadata key length is invalid");
            }
            if (value.length > MAX_METADATA_VALUE_BYTES) {
                throw new IllegalArgumentException("STREAM metadata value is too large");
            }
            size += 1 + key.length + 2 + value.length;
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

    private static Map<String, String> decodeMetadata(byte[] bytes, int offset, int length) {
        if (length == 0) {
            throw new IllegalArgumentException("STREAM metadata payload is empty");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes, offset, length);
        int count = Byte.toUnsignedInt(buffer.get());
        Map<String, String> metadata = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            if (buffer.remaining() < 1) {
                throw new IllegalArgumentException("STREAM metadata key length is missing");
            }
            int keyLength = Byte.toUnsignedInt(buffer.get());
            if (keyLength == 0 || buffer.remaining() < keyLength) {
                throw new IllegalArgumentException("STREAM metadata key is invalid");
            }
            byte[] keyBytes = new byte[keyLength];
            buffer.get(keyBytes);
            if (buffer.remaining() < 2) {
                throw new IllegalArgumentException("STREAM metadata value length is missing");
            }
            int valueLength = Short.toUnsignedInt(buffer.getShort());
            if (buffer.remaining() < valueLength) {
                throw new IllegalArgumentException("STREAM metadata value is invalid");
            }
            byte[] valueBytes = new byte[valueLength];
            buffer.get(valueBytes);
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            String previous =
                    metadata.putIfAbsent(key, new String(valueBytes, StandardCharsets.UTF_8));
            if (previous != null) {
                throw new IllegalArgumentException("STREAM metadata contains duplicate key");
            }
        }
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("STREAM metadata contains trailing bytes");
        }
        return Map.copyOf(metadata);
    }
}
