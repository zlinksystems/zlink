package systems.zlink.framework.runtime.messaging;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReferenceArray;

/** Direct protobuf v3 wire codec and Framework validation for channel envelope headers. */
public final class ZLinkChannelEnvelope {
    public static final int KIND_REQUEST = 1;
    public static final int KIND_RESPONSE = 2;
    public static final int KIND_COMMAND = 3;
    public static final int KIND_PUBLISH = 4;
    public static final int KIND_ERROR = 5;
    public static final String DEFAULT_CONTENT_TYPE = ZLinkFrameworkJsonProfile.CONTENT_TYPE;

    private ZLinkChannelEnvelope() {}

    public record Header(
            int kind,
            String channelName,
            String messageName,
            String contentType,
            String correlationId,
            String deadline,
            String topic,
            String errorCode,
            String errorMessage,
            String source,
            Map<String, String> metadata,
            String flowId,
            ZLinkFlowOrigin flowOrigin) {
        public Header {
            channelName = channelName == null ? "" : channelName;
            messageName = messageName == null ? "" : messageName;
            contentType = contentType == null ? DEFAULT_CONTENT_TYPE : contentType;
            metadata = metadata == null || metadata.isEmpty() ? Map.of() : Map.copyOf(metadata);
        }

        public boolean canCorrelateReply() {
            if (correlationId == null || correlationId.isEmpty() || correlationId.length() > 64)
                return false;
            for (int i = 0; i < correlationId.length(); i++) {
                char c = correlationId.charAt(i);
                if (c == '\0' || c > 0x7f) return false;
            }
            return true;
        }

        public boolean isError() {
            return kind == KIND_ERROR;
        }
    }

    /** Owns the generated protobuf prefix for each registered envelope kind. */
    public static final class PreparedNames {
        private final String channelName;
        private final String messageName;
        private final String contentType;
        private final AtomicReferenceArray<Prefix> prefixes =
                new AtomicReferenceArray<>(KIND_ERROR);

        public PreparedNames(String channelName, String messageName, String contentType) {
            this.channelName = channelName;
            this.messageName = messageName;
            this.contentType = contentType;
        }

        public PreparedNames(String messageName, PreparedNames contentNames) {
            this(null, messageName, contentNames.contentType);
        }

        private byte[] prefix(Header header) {
            int slot = header.kind() - 1;
            if (slot < 0 || slot >= prefixes.length()) {
                return ZLinkChannelHeaderWireCodec.EMPTY_BYTES;
            }
            Prefix current = prefixes.get(slot);
            if (current != null && current.matches(header)) return current.bytes();
            var fresh =
                    new Prefix(
                            header.channelName(),
                            header.messageName(),
                            header.contentType(),
                            ZLinkChannelHeaderWireCodec.encodeFixedFields(header));
            if (prefixes.compareAndSet(slot, current, fresh)) return fresh.bytes();
            Prefix published = prefixes.get(slot);
            return published.matches(header) ? published.bytes() : fresh.bytes();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof PreparedNames p
                    && Objects.equals(channelName, p.channelName)
                    && Objects.equals(messageName, p.messageName)
                    && Objects.equals(contentType, p.contentType);
        }

        @Override
        public int hashCode() {
            return Objects.hash(channelName, messageName, contentType);
        }
    }

    private record Prefix(
            String channelName, String messageName, String contentType, byte[] bytes) {
        boolean matches(Header header) {
            return channelName.equals(header.channelName())
                    && messageName.equals(header.messageName())
                    && contentType.equals(header.contentType());
        }
    }

    public static String newCorrelationId() {
        return ZLinkServiceOperationIds.correlationId(ZLinkServiceOperationIds.next());
    }

    public static Header create(
            int kind,
            String channelName,
            String messageName,
            String contentType,
            String topic,
            Map<String, String> metadata,
            ZLinkFlowContext.State flowState) {
        return create(
                kind,
                channelName,
                messageName,
                contentType,
                topic,
                metadata,
                flowState,
                kind == KIND_REQUEST ? ZLinkServiceOperationIds.next() : null);
    }

    public static Header create(
            int kind,
            String channelName,
            String messageName,
            String contentType,
            String topic,
            Map<String, String> metadata,
            ZLinkFlowContext.State flowState,
            UUID operationId) {
        return create(
                kind,
                channelName,
                messageName,
                contentType,
                topic,
                metadata,
                flowState,
                operationId,
                null);
    }

    /** {@code deadline} is the {@link ZLinkRequestDeadline} text of a request, or null. */
    public static Header create(
            int kind,
            String channelName,
            String messageName,
            String contentType,
            String topic,
            Map<String, String> metadata,
            ZLinkFlowContext.State flowState,
            UUID operationId,
            String deadline) {
        return new Header(
                kind,
                channelName,
                messageName,
                contentType,
                kind == KIND_REQUEST ? ZLinkServiceOperationIds.correlationId(operationId) : null,
                deadline,
                topic,
                null,
                null,
                null,
                metadata,
                flowState == null ? null : flowState.flowId(),
                flowState == null ? null : flowState.origin());
    }

    public static Header reply(Header request) {
        return reply(request, request.messageName());
    }

    public static Header reply(Header request, String messageName) {
        return new Header(
                KIND_RESPONSE,
                request.channelName(),
                messageName,
                request.contentType(),
                request.correlationId(),
                null,
                null,
                null,
                null,
                null,
                Map.of(),
                request.flowId(),
                request.flowOrigin());
    }

    public static Header error(
            Header request,
            ZLinkFrameworkErrorKind kind,
            String message,
            Map<String, String> metadata) {
        var effective = kind == null ? ZLinkFrameworkErrorKind.INTERNAL_FAILURE : kind;
        return new Header(
                KIND_ERROR,
                request == null || request.channelName().isEmpty()
                        ? "unknown"
                        : request.channelName(),
                request == null || request.messageName().isEmpty()
                        ? "unknown"
                        : request.messageName(),
                DEFAULT_CONTENT_TYPE,
                request == null ? null : request.correlationId(),
                null,
                null,
                errorCodeName(effective),
                message == null ? "" : message,
                null,
                metadata,
                request == null ? null : request.flowId(),
                request == null ? null : request.flowOrigin());
    }

    public static Message encodeHeader(Header header) {
        return Message.from(encodeHeaderBytes(header));
    }

    public static byte[] encodeHeaderBytes(Header header) {
        return encodeHeaderBytes(header, null);
    }

    public static byte[] encodeHeaderBytes(Header header, PreparedNames names) {
        try {
            byte[] prefix =
                    names == null ? ZLinkChannelHeaderWireCodec.EMPTY_BYTES : names.prefix(header);
            int tailSize =
                    ZLinkChannelHeaderWireCodec.validateAndComputeSize(header, prefix.length == 0);
            return ZLinkChannelHeaderWireCodec.encodeBytes(prefix, header, tailSize);
        } catch (RuntimeException failure) {
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
    }

    private static HeaderEncoding prepareHeader(
            Header header,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        try {
            byte[] prefix = resolvePrefix(header, channelNames, names, contentNames);
            int tailSize =
                    ZLinkChannelHeaderWireCodec.validateAndComputeSize(header, prefix.length == 0);
            return new HeaderEncoding(prefix, header, tailSize);
        } catch (RuntimeException failure) {
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
    }

    private static byte[] resolvePrefix(
            Header header,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        PreparedNames owner =
                names != null ? names : channelNames != null ? channelNames : contentNames;
        return owner == null ? ZLinkChannelHeaderWireCodec.EMPTY_BYTES : owner.prefix(header);
    }

    /** A validated header ready to write into the service frame or a standalone header part. */
    public static final class HeaderEncoding {
        private final byte[] prefix;
        private final Header header;
        private final int tailSize;

        private HeaderEncoding(byte[] prefix, Header header, int tailSize) {
            this.prefix = prefix;
            this.header = header;
            this.tailSize = tailSize;
        }

        public int size() {
            return prefix.length + tailSize;
        }

        public ByteBuffer buffer() {
            return ByteBuffer.wrap(
                    ZLinkChannelHeaderWireCodec.encodeBytes(prefix, header, tailSize));
        }

        public void writeTo(ByteBuffer target) {
            ZLinkChannelHeaderWireCodec.writeToBuffer(prefix, header, tailSize, target);
        }
    }

    public static List<Message> encode(Header header, Message body) {
        return ZLinkFrameworkMultipartView.encoded(prepareHeader(header, null, null, null), body);
    }

    public static List<Message> encode(Header header, ZLinkFrameworkMultipartView body) {
        return ZLinkFrameworkMultipartView.encoded(prepareHeader(header, null, null, null), body);
    }

    public static List<Message> encode(
            Header header,
            ZLinkFrameworkMultipartView body,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        return ZLinkFrameworkMultipartView.encoded(
                prepareHeader(header, channelNames, names, contentNames), body);
    }

    public static List<Message> encode(
            Header header,
            Message body,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        return ZLinkFrameworkMultipartView.encoded(
                prepareHeader(header, channelNames, names, contentNames), body);
    }

    public static List<Message> encodeRecord(Header header, Message body) {
        return ZLinkRecordCodec.channelMessage(encode(header, body));
    }

    /**
     * Encodes a single-part ClientServer {@code CHANNEL} record directly from a prepared header and
     * payload without allocating an intermediate multipart view or single-element {@code List}.
     */
    public static Message encodeChannelRecord(
            Header header,
            ZLinkFrameworkMultipartView body,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        byte[] prefix;
        int tailSize;
        try {
            prefix = resolvePrefix(header, channelNames, names, contentNames);
            tailSize =
                    ZLinkChannelHeaderWireCodec.validateAndComputeSize(header, prefix.length == 0);
        } catch (RuntimeException failure) {
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
        int headBytes = prefix.length + tailSize;
        return ZLinkRecordCodec.channelRecordMessage(
                headBytes, prefix, header, ZLinkChannelHeaderWireCodec::writeDirect, body);
    }

    public static ChannelRecord decodeRecord(List<Message> parts, boolean captureFlow) {
        ZLinkRecordCodec.Ranges ranges;
        try {
            ranges = ZLinkRecordCodec.messages(parts).requireKind(ZLinkRecordCodec.CHANNEL);
        } catch (IllegalArgumentException failure) {
            throw protocolError(failure.getMessage(), failure);
        }
        return decodeRecord(ranges, captureFlow);
    }

    public static ChannelRecord decodeRecord(ZLinkRecordCodec.Ranges ranges, boolean captureFlow) {
        return new ChannelRecord(
                decodeHeaderNonConsuming(ranges.head(), captureFlow), ranges.payload());
    }

    public record ChannelRecord(Header header, ByteBuffer payload) {
        public String packetName() {
            return header.messageName();
        }
    }

    public static Header decodeHeader(Message part, boolean captureFlow) {
        return decodeHeader(part.dataBuffer(), captureFlow);
    }

    public static Header decodeHeader(ByteBuffer bytes, boolean captureFlow) {
        return decodeHeaderInternal(bytes, captureFlow, true);
    }

    private static Header decodeHeaderNonConsuming(ByteBuffer bytes, boolean captureFlow) {
        return decodeHeaderInternal(bytes, captureFlow, false);
    }

    private static Header decodeHeaderInternal(
            ByteBuffer bytes, boolean captureFlow, boolean consume) {
        return ZLinkChannelHeaderWireCodec.decodeHeader(bytes, captureFlow, consume);
    }

    static void validateHeader(
            Header header,
            boolean captureFlow,
            boolean hasFlowId,
            boolean hasFlowOrigin,
            int metadataBytes) {
        if (header.kind() < KIND_REQUEST || header.kind() > KIND_ERROR)
            throw protocolError("ZLink envelope kind is invalid", null);
        requireString("channelName", header.channelName());
        requireString("messageName", header.messageName());
        requireString("contentType", header.contentType());
        requireString("correlationId", header.correlationId());
        requireString("deadline", header.deadline());
        requireString("errorCode", header.errorCode());
        requireString("errorMessage", header.errorMessage());
        requireString("source", header.source());
        requireString("topic", header.topic());
        if (header.correlationId() != null && !header.canCorrelateReply())
            throw protocolError("ZLink envelope correlationId must be 1..64 byte ASCII", null);
        validateMetadata(header.metadata());
        validateMetadataSize(metadataBytes);
        if (captureFlow) validateFlow(header, hasFlowId, hasFlowOrigin);
    }

    static void validateMetadataSize(int metadataBytes) {
        if (metadataBytes > ServiceWireValidator.BOUNDS.metadataBytes) {
            throw protocolError(
                    "ZLink envelope metadata exceeds "
                            + ServiceWireValidator.BOUNDS.metadataBytes
                            + " encoded bytes",
                    null);
        }
    }

    private static void validateMetadata(Map<String, String> metadata) {
        if (metadata.isEmpty()) return;
        for (var entry : metadata.entrySet()) {
            if (entry.getKey().isEmpty())
                throw protocolError("ZLink envelope metadata key is required", null);
            requireString("metadata key", entry.getKey());
            requireString("metadata value", entry.getValue());
        }
    }

    static void validateFlowPair(String flowId, ZLinkFlowOrigin flowOrigin) {
        if ((flowId == null) != (flowOrigin == null))
            throw protocolError("ZLink envelope flow id and origin must be present together", null);
        if (flowId != null) {
            requireString("flowId", flowId);
            if (!ZLinkFlowContext.isValidFlowId(flowId))
                throw protocolError("ZLink envelope flow id must be UUIDv7", null);
        }
    }

    private static void validateFlow(Header header, boolean hasFlowId, boolean hasFlowOrigin) {
        if (hasFlowId != hasFlowOrigin)
            throw protocolError("ZLink envelope flow id and origin must be present together", null);
        if (hasFlowOrigin && header.flowOrigin() == null)
            throw protocolError("ZLink envelope flow origin is invalid", null);
        if (header.flowId() != null) {
            requireString("flowId", header.flowId());
            if (!ZLinkFlowContext.isValidFlowId(header.flowId()))
                throw protocolError("ZLink envelope flow id must be UUIDv7", null);
        }
    }

    private static void requireString(String field, String value) {
        if (value == null) return;
        if (value.indexOf('\0') >= 0)
            throw protocolError("ZLink envelope " + field + " must not contain NUL", null);
    }

    /** Best-effort parse for reply paths that may also receive an unwrapped error body. */
    public static Header tryDecodeHeader(List<Message> parts, boolean captureFlow) {
        if (parts == null || parts.isEmpty()) return null;
        try {
            return decodeHeader(ZLinkFrameworkMultipartView.buffer(parts, 0), captureFlow);
        } catch (ZLinkFrameworkException ignored) {
            return null;
        }
    }

    /**
     * The time until the deadline of a received request. Empty when the header has no deadline, or
     * one that cannot be read or has already passed by the clock of this host: such a request
     * counts as one without a deadline (03-client-server-channel §5.4).
     */
    public static Optional<Duration> remainingTime(List<Message> parts) {
        Header header = tryDecodeHeader(parts, false);
        Instant deadline = header == null ? null : ZLinkRequestDeadline.parse(header.deadline());
        return deadline == null
                ? Optional.empty()
                : Optional.of(Duration.between(Instant.now(), deadline))
                        .filter(Duration::isPositive);
    }

    public static Header decodeDispatchHeader(List<Message> parts, boolean captureFlow) {
        if (parts == null || parts.isEmpty()) {
            throw protocolError("ZLink envelope header is missing", null);
        }
        try {
            return decodeHeader(ZLinkFrameworkMultipartView.buffer(parts, 0), captureFlow);
        } catch (ZLinkFrameworkException failure) {
            if (failure instanceof HeaderDecodeException decodedFailure) throw decodedFailure;
            throw new HeaderDecodeException(null, failure);
        }
    }

    static HeaderDecodeException headerDecodeException(Header header, Exception cause) {
        return new HeaderDecodeException(header, cause);
    }

    public record DispatchPacket(
            String packetName, List<Message> parts, int payloadIndex, Header header) {
        public Message payload() {
            return parts.get(payloadIndex);
        }
    }

    public static DispatchPacket decodeDispatchPacket(List<Message> parts, Header decodedHeader) {
        Header header = decodedHeader == null ? decodeDispatchHeader(parts, false) : decodedHeader;
        return new DispatchPacket(header.messageName(), parts, bodyIndex(parts), header);
    }

    private static int bodyIndex(List<Message> parts) {
        if (parts.size() < 2) throw protocolError("ZLink envelope body part is missing", null);
        return 1;
    }

    public static String errorCodeName(ZLinkFrameworkErrorKind kind) {
        return switch (kind == null ? ZLinkFrameworkErrorKind.INTERNAL_FAILURE : kind) {
            case NOT_FOUND -> "not_found";
            case ALREADY_EXISTS -> "already_exists";
            case TYPE_MISMATCH -> "type_mismatch";
            case NOT_CONFIGURED -> "not_configured";
            case REJECTED -> "rejected";
            case UNAVAILABLE -> "unavailable";
            case DEADLINE_EXCEEDED -> "deadline_exceeded";
            case SHUTTING_DOWN -> "shutting_down";
            case PROTOCOL_ERROR -> "protocol_error";
            case INVALID_OPERATION -> "invalid_operation";
            case DATA_LOST -> "data_lost";
            case INTERNAL_FAILURE -> "internal_failure";
        };
    }

    public static ZLinkFrameworkErrorKind errorKindFromCode(String code) {
        if (code == null) return ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
        return switch (code) {
            case "not_found" -> ZLinkFrameworkErrorKind.NOT_FOUND;
            case "already_exists" -> ZLinkFrameworkErrorKind.ALREADY_EXISTS;
            case "type_mismatch" -> ZLinkFrameworkErrorKind.TYPE_MISMATCH;
            case "not_configured" -> ZLinkFrameworkErrorKind.NOT_CONFIGURED;
            case "rejected" -> ZLinkFrameworkErrorKind.REJECTED;
            case "unavailable" -> ZLinkFrameworkErrorKind.UNAVAILABLE;
            case "deadline_exceeded" -> ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED;
            case "shutting_down" -> ZLinkFrameworkErrorKind.SHUTTING_DOWN;
            case "protocol_error" -> ZLinkFrameworkErrorKind.PROTOCOL_ERROR;
            case "invalid_operation" -> ZLinkFrameworkErrorKind.INVALID_OPERATION;
            case "data_lost" -> ZLinkFrameworkErrorKind.DATA_LOST;
            case "internal_failure" -> ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
            default -> ZLinkFrameworkErrorKind.PROTOCOL_ERROR;
        };
    }

    public static int flowOriginWireValue(ZLinkFlowOrigin origin) {
        return switch (origin) {
            case INBOUND -> 1;
            case TIMER -> 2;
            case APPLICATION -> 3;
            case LIFECYCLE -> 4;
        };
    }

    public static ZLinkFlowOrigin flowOriginFromWire(int value) {
        return switch (value) {
            case 1 -> ZLinkFlowOrigin.INBOUND;
            case 2 -> ZLinkFlowOrigin.TIMER;
            case 3 -> ZLinkFlowOrigin.APPLICATION;
            case 4 -> ZLinkFlowOrigin.LIFECYCLE;
            default -> throw protocolError("ZLink envelope flow origin is invalid", null);
        };
    }

    private static ZLinkFrameworkException protocolError(String message, Throwable cause) {
        return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, message, cause);
    }

    /** Returns the validated correlation header for an error reply, or null if uncorrelatable. */
    public static Header replyableHeader(Throwable failure) {
        return failure instanceof HeaderDecodeException decoded && decoded.header() != null
                ? decoded.header()
                : null;
    }

    public static final class HeaderDecodeException extends ZLinkFrameworkException {
        private final Header header;

        private HeaderDecodeException(Header header, Exception cause) {
            super(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, cause.getMessage(), cause);
            this.header = header;
        }

        public Header header() {
            return header;
        }
    }
}
