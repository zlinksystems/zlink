package systems.zlink.framework.runtime.messaging;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;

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

import zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader;
import zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReferenceArray;

/** Generated-protobuf codec and Framework validation for channel envelope headers. */
public final class ZLinkChannelEnvelope {
    public static final int KIND_REQUEST = 1;
    public static final int KIND_RESPONSE = 2;
    public static final int KIND_COMMAND = 3;
    public static final int KIND_PUBLISH = 4;
    public static final int KIND_ERROR = 5;
    public static final String DEFAULT_CONTENT_TYPE = ZLinkFrameworkJsonProfile.CONTENT_TYPE;
    private static final int WIRE_VARINT = 0;
    private static final int WIRE_LENGTH_DELIMITED = 2;
    private static final int KIND_TAG = (ChannelHeader.KIND_FIELD_NUMBER << 3) | WIRE_VARINT;
    private static final int CHANNEL_NAME_TAG =
            (ChannelHeader.CHANNEL_NAME_FIELD_NUMBER << 3) | WIRE_LENGTH_DELIMITED;
    private static final int MESSAGE_NAME_TAG =
            (ChannelHeader.MESSAGE_NAME_FIELD_NUMBER << 3) | WIRE_LENGTH_DELIMITED;
    private static final int CONTENT_TYPE_TAG =
            (ChannelHeader.CONTENT_TYPE_FIELD_NUMBER << 3) | WIRE_LENGTH_DELIMITED;
    private static final int CORRELATION_ID_TAG =
            (ChannelHeader.CORRELATION_ID_FIELD_NUMBER << 3) | WIRE_LENGTH_DELIMITED;
    // Native header parts are direct buffers. protobuf-java parses those by duplicating the
    // buffer into a fresh byte[] per call when its Unsafe decoder is unavailable, so the decoder
    // copies the header once into this per-thread array instead. Headers within the fixed fields
    // plus MAX_METADATA_BYTES fit; a larger one uses its own array and is not retained.
    private static final int RETAINED_HEADER_SCRATCH_BYTES = 4096;
    private static final ThreadLocal<byte[]> HEADER_SCRATCH =
            ThreadLocal.withInitial(() -> new byte[512]);
    private static final Comparator<String> UTF8_ORDER =
            (left, right) -> {
                int leftIndex = 0;
                int rightIndex = 0;
                while (leftIndex < left.length() && rightIndex < right.length()) {
                    int leftCodePoint = left.codePointAt(leftIndex);
                    int rightCodePoint = right.codePointAt(rightIndex);
                    if (leftCodePoint != rightCodePoint)
                        return Integer.compare(leftCodePoint, rightCodePoint);
                    leftIndex += Character.charCount(leftCodePoint);
                    rightIndex += Character.charCount(rightCodePoint);
                }
                return Integer.compare(left.length() - leftIndex, right.length() - rightIndex);
            };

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

        private ByteString prefix(Header header) {
            int slot = header.kind() - 1;
            if (slot < 0 || slot >= prefixes.length()) return ByteString.EMPTY;
            Prefix current = prefixes.get(slot);
            if (current != null && current.matches(header)) return current.bytes();
            var fresh =
                    new Prefix(
                            header.channelName(),
                            header.messageName(),
                            header.contentType(),
                            fixedFields(header).build().toByteString());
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
            String channelName, String messageName, String contentType, ByteString bytes) {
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
        return createWithCorrelationId(
                kind,
                channelName,
                messageName,
                contentType,
                topic,
                metadata,
                flowState,
                kind == KIND_REQUEST ? ZLinkServiceOperationIds.correlationId(operationId) : null);
    }

    public static Header createWithCorrelationId(
            int kind,
            String channelName,
            String messageName,
            String contentType,
            String topic,
            Map<String, String> metadata,
            ZLinkFlowContext.State flowState,
            String correlationId) {
        return new Header(
                kind,
                channelName,
                messageName,
                contentType,
                kind == KIND_REQUEST ? correlationId : null,
                null,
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
            ByteString prefix = names == null ? ByteString.EMPTY : names.prefix(header);
            if (!prefix.isEmpty() && isFastCorrelationId(header)) {
                String correlationId = header.correlationId();
                int prefixSize = prefix.size();
                byte[] bytes = new byte[prefixSize + correlationIdWireSize(correlationId)];
                prefix.copyTo(bytes, 0);
                writeCorrelationIdOnly(correlationId, bytes, prefixSize);
                return bytes;
            }
            ChannelHeader encoded = toProto(header, prefix.isEmpty());
            return prefix.isEmpty() ? encoded.toByteArray() : encodePreparedBytes(prefix, encoded);
        } catch (RuntimeException failure) {
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
    }

    private static boolean isFastCorrelationId(Header header) {
        String correlationId = header.correlationId();
        if (correlationId == null
                || header.deadline() != null
                || header.errorCode() != null
                || header.errorMessage() != null
                || header.flowId() != null
                || header.flowOrigin() != null
                || header.source() != null
                || header.topic() != null
                || !header.metadata().isEmpty()) {
            return false;
        }
        int len = correlationId.length();
        if (len > 0x7f) return false;
        for (int i = 0; i < len; i++) {
            char c = correlationId.charAt(i);
            if (c == '\0' || c > 0x7f) return false;
        }
        return true;
    }

    private static int correlationIdWireSize(String correlationId) {
        return 1 + 1 + correlationId.length();
    }

    private static void writeCorrelationIdOnly(String correlationId, ByteBuffer target) {
        int len = correlationId.length();
        target.put((byte) CORRELATION_ID_TAG);
        target.put((byte) len);
        for (int i = 0; i < len; i++) {
            target.put((byte) correlationId.charAt(i));
        }
    }

    private static void writeCorrelationIdOnly(String correlationId, byte[] target, int offset) {
        int len = correlationId.length();
        target[offset++] = (byte) CORRELATION_ID_TAG;
        target[offset++] = (byte) len;
        for (int i = 0; i < len; i++) {
            target[offset + i] = (byte) correlationId.charAt(i);
        }
    }

    private static void writeCorrelationHeader(
            ByteString prefix, String correlationId, ByteBuffer target) {
        prefix.copyTo(target);
        writeCorrelationIdOnly(correlationId, target);
    }

    private static byte[] encodePreparedBytes(ByteString prefix, ChannelHeader encoded) {
        int prefixSize = prefix.size();
        int encodedSize = encoded.getSerializedSize();
        byte[] bytes = new byte[prefixSize + encodedSize];
        prefix.copyTo(bytes, 0);
        try {
            var output = CodedOutputStream.newInstance(bytes, prefixSize, encodedSize);
            encoded.writeTo(output);
            output.checkNoSpaceLeft();
            return bytes;
        } catch (IOException failure) {
            throw protocolError("could not write ZLink envelope header", failure);
        }
    }

    private static HeaderEncoding prepareHeader(
            Header header,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        try {
            ByteString prefix = resolvePrefix(header, channelNames, names, contentNames);
            if (!prefix.isEmpty() && isFastCorrelationId(header)) {
                return new HeaderEncoding(prefix, null, header.correlationId());
            }
            return new HeaderEncoding(prefix, toProto(header, prefix.isEmpty()), null);
        } catch (RuntimeException failure) {
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
    }

    private static ByteString resolvePrefix(
            Header header,
            PreparedNames channelNames,
            PreparedNames names,
            PreparedNames contentNames) {
        PreparedNames owner =
                names != null ? names : channelNames != null ? channelNames : contentNames;
        return owner == null ? ByteString.EMPTY : owner.prefix(header);
    }

    /** A validated header ready to write into the service frame or a standalone header part. */
    public static final class HeaderEncoding {
        private final ByteString prefix;
        private final ChannelHeader header;
        private final String correlationId;

        private HeaderEncoding(ByteString prefix, ChannelHeader header, String correlationId) {
            this.prefix = prefix;
            this.header = header;
            this.correlationId = correlationId;
        }

        public int size() {
            return prefix.size()
                    + (correlationId != null
                            ? correlationIdWireSize(correlationId)
                            : header.getSerializedSize());
        }

        public ByteBuffer buffer() {
            var target = ByteBuffer.allocate(size());
            writeTo(target);
            return target.flip();
        }

        public void writeTo(ByteBuffer target) {
            if (correlationId != null) {
                writeCorrelationHeader(prefix, correlationId, target);
            } else {
                writeHeader(prefix, header, target);
            }
        }
    }

    private static void writeHeader(ByteString prefix, ChannelHeader header, ByteBuffer target) {
        try {
            prefix.copyTo(target);
            if (header.getSerializedSize() > 0) {
                var output = CodedOutputStream.newInstance(target);
                header.writeTo(output);
                output.flush();
            }
        } catch (IOException failure) {
            throw protocolError("could not write ZLink envelope header", failure);
        }
    }

    private static ChannelHeader.Builder fixedFields(Header header) {
        requireEncodableString(header.channelName());
        requireEncodableString(header.messageName());
        requireEncodableString(header.contentType());
        return ChannelHeader.newBuilder()
                .setKindValue(header.kind())
                .setChannelName(header.channelName())
                .setMessageName(header.messageName())
                .setContentType(header.contentType());
    }

    private static ChannelHeader toProto(Header header, boolean includeFixedFields) {
        validateFlowPair(header.flowId(), header.flowOrigin());
        validateMetadata(header.metadata());
        validateEncodingStrings(header);
        if (!includeFixedFields
                && header.correlationId() == null
                && header.deadline() == null
                && header.errorCode() == null
                && header.errorMessage() == null
                && header.flowId() == null
                && header.flowOrigin() == null
                && header.source() == null
                && header.topic() == null
                && header.metadata().isEmpty()) {
            return ChannelHeader.getDefaultInstance();
        }
        var builder = includeFixedFields ? fixedFields(header) : ChannelHeader.newBuilder();
        if (header.correlationId() != null) builder.setCorrelationId(header.correlationId());
        if (header.deadline() != null) builder.setDeadline(header.deadline());
        if (header.errorCode() != null) builder.setErrorCode(header.errorCode());
        if (header.errorMessage() != null) builder.setErrorMessage(header.errorMessage());
        if (header.flowId() != null) builder.setFlowId(header.flowId());
        if (header.flowOrigin() != null)
            builder.setFlowOriginValue(flowOriginWireValue(header.flowOrigin()));
        if (header.source() != null) builder.setSource(header.source());
        if (header.topic() != null) builder.setTopic(header.topic());
        int metadataBytes = 0;
        if (!header.metadata().isEmpty()) {
            var entries = new ArrayList<>(header.metadata().entrySet());
            entries.sort(Map.Entry.comparingByKey(UTF8_ORDER));
            for (var entry : entries) {
                MetadataEntry metadata =
                        MetadataEntry.newBuilder()
                                .setKey(entry.getKey())
                                .setValue(entry.getValue())
                                .build();
                metadataBytes +=
                        CodedOutputStream.computeMessageSize(
                                ChannelHeader.METADATA_FIELD_NUMBER, metadata);
                builder.addMetadata(metadata);
            }
        }
        ChannelHeader encoded = builder.build();
        validateMetadataSize(metadataBytes);
        return encoded;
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
        ByteString prefix;
        ChannelHeader encoded = null;
        String fastCorrelationId = null;
        try {
            prefix = resolvePrefix(header, channelNames, names, contentNames);
            if (!prefix.isEmpty() && isFastCorrelationId(header)) {
                fastCorrelationId = header.correlationId();
            } else {
                encoded = toProto(header, prefix.isEmpty());
            }
        } catch (RuntimeException failure) {
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
        if (fastCorrelationId != null) {
            int headBytes = prefix.size() + correlationIdWireSize(fastCorrelationId);
            return ZLinkRecordCodec.channelRecordMessage(
                    headBytes,
                    prefix,
                    fastCorrelationId,
                    ZLinkChannelEnvelope::writeCorrelationHeader,
                    body);
        }
        int headBytes = prefix.size() + encoded.getSerializedSize();
        return ZLinkRecordCodec.channelRecordMessage(
                headBytes, prefix, encoded, ZLinkChannelEnvelope::writeHeader, body);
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
        int start = bytes == null ? 0 : bytes.position();
        if (bytes != null) {
            Header fast = tryDecodeHeaderFast(bytes, start, bytes.limit());
            if (fast != null) {
                if (consume) bytes.position(bytes.limit());
                return fast;
            }
        }
        ChannelHeader decoded;
        try {
            CodedInputStream input = headerInput(bytes, start);
            decoded = ChannelHeader.parser().parseFrom(input);
            input.checkLastTagWas(0);
        } catch (InvalidProtocolBufferException | RuntimeException failure) {
            if (consume && bytes != null) bytes.position(start);
            if (failure instanceof ZLinkFrameworkException frameworkError) throw frameworkError;
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }
        try {
            Header header = fromProto(decoded, captureFlow);
            if (consume && bytes != null) bytes.position(bytes.limit());
            return header;
        } catch (ZLinkFrameworkException failure) {
            if (consume && bytes != null) bytes.position(start);
            throw new HeaderDecodeException(correlationCandidate(decoded), failure);
        } catch (RuntimeException failure) {
            if (consume && bytes != null) bytes.position(start);
            throw new HeaderDecodeException(
                    correlationCandidate(decoded),
                    protocolError(
                            "invalid ZLink envelope header: " + failure.getMessage(), failure));
        }
    }

    private static Header tryDecodeHeaderFast(ByteBuffer bytes, int start, int limit) {
        if (start >= limit) return null;
        int pos = start;
        int kind = 0;
        String channelName = "";
        String messageName = "";
        String contentType = "";
        String correlationId = null;
        boolean hasArray = bytes.hasArray();
        byte[] backing = hasArray ? bytes.array() : null;
        int arrayOffset = hasArray ? bytes.arrayOffset() : 0;

        while (pos < limit) {
            int tag = bytes.get(pos++);
            if (tag <= 0) return null;
            switch (tag) {
                case KIND_TAG -> {
                    if (pos >= limit) return null;
                    int value = bytes.get(pos++);
                    if (value < 0) return null;
                    kind = value;
                }
                case CHANNEL_NAME_TAG -> {
                    String value =
                            readAsciiString(bytes, backing, arrayOffset, hasArray, pos, limit);
                    if (value == null) return null;
                    channelName = value;
                    pos += 1 + value.length();
                }
                case MESSAGE_NAME_TAG -> {
                    String value =
                            readAsciiString(bytes, backing, arrayOffset, hasArray, pos, limit);
                    if (value == null) return null;
                    messageName = value;
                    pos += 1 + value.length();
                }
                case CONTENT_TYPE_TAG -> {
                    String value =
                            readAsciiString(bytes, backing, arrayOffset, hasArray, pos, limit);
                    if (value == null) return null;
                    contentType = value;
                    pos += 1 + value.length();
                }
                case CORRELATION_ID_TAG -> {
                    String value =
                            readAsciiString(bytes, backing, arrayOffset, hasArray, pos, limit);
                    if (value == null || value.isEmpty() || value.length() > 64) return null;
                    correlationId = value;
                    pos += 1 + value.length();
                }
                default -> {
                    return null;
                }
            }
        }
        if (kind < KIND_REQUEST || kind > KIND_ERROR) return null;
        return new Header(
                kind,
                channelName,
                messageName,
                contentType,
                correlationId,
                null,
                null,
                null,
                null,
                null,
                Map.of(),
                null,
                null);
    }

    private static String readAsciiString(
            ByteBuffer bytes,
            byte[] backing,
            int arrayOffset,
            boolean hasArray,
            int lenPos,
            int limit) {
        if (lenPos >= limit) return null;
        int len = bytes.get(lenPos);
        if (len < 0) return null;
        int strStart = lenPos + 1;
        int strEnd = strStart + len;
        if (strEnd > limit) return null;
        if (len == 0) return "";
        if (hasArray) {
            int offset = arrayOffset + strStart;
            int end = offset + len;
            for (int i = offset; i < end; i++) {
                if (backing[i] <= 0) return null;
            }
            return new String(backing, offset, len, StandardCharsets.ISO_8859_1);
        }
        byte[] tmp = new byte[len];
        for (int i = 0; i < len; i++) {
            byte b = bytes.get(strStart + i);
            if (b <= 0) return null;
            tmp[i] = b;
        }
        return new String(tmp, StandardCharsets.ISO_8859_1);
    }

    private static CodedInputStream headerInput(ByteBuffer bytes, int start) {
        int length = bytes.remaining();
        if (bytes.hasArray())
            return CodedInputStream.newInstance(bytes.array(), bytes.arrayOffset() + start, length);
        byte[] scratch = HEADER_SCRATCH.get();
        if (scratch.length < length) {
            scratch = new byte[length];
            if (length <= RETAINED_HEADER_SCRATCH_BYTES) HEADER_SCRATCH.set(scratch);
        }
        bytes.get(start, scratch, 0, length);
        return CodedInputStream.newInstance(scratch, 0, length);
    }

    private static Header fromProto(ChannelHeader proto, boolean captureFlow) {
        int metadataCount = proto.getMetadataCount();
        Map<String, String> metadata;
        int metadataBytes = 0;
        if (metadataCount == 0) {
            metadata = Map.of();
        } else {
            metadata = HashMap.newHashMap(metadataCount);
            for (MetadataEntry entry : proto.getMetadataList()) {
                var withoutUnknownFields =
                        entry.getUnknownFields().asMap().isEmpty()
                                ? entry
                                : entry.toBuilder()
                                        .setUnknownFields(UnknownFieldSet.getDefaultInstance())
                                        .build();
                metadataBytes +=
                        CodedOutputStream.computeMessageSize(
                                ChannelHeader.METADATA_FIELD_NUMBER, withoutUnknownFields);
                if (metadata.putIfAbsent(entry.getKey(), entry.getValue()) != null)
                    throw protocolError("duplicate envelope metadata key", null);
            }
        }
        boolean hasFlowId = captureFlow && proto.hasFlowId();
        boolean hasFlowOrigin = captureFlow && proto.hasFlowOrigin();
        String flowId = hasFlowId ? proto.getFlowId() : null;
        ZLinkFlowOrigin origin =
                hasFlowOrigin ? flowOriginFromWire(proto.getFlowOriginValue()) : null;
        Header header =
                new Header(
                        proto.getKindValue(),
                        proto.getChannelName(),
                        proto.getMessageName(),
                        proto.getContentType(),
                        proto.hasCorrelationId() ? proto.getCorrelationId() : null,
                        proto.hasDeadline() ? proto.getDeadline() : null,
                        proto.hasTopic() ? proto.getTopic() : null,
                        proto.hasErrorCode() ? proto.getErrorCode() : null,
                        proto.hasErrorMessage() ? proto.getErrorMessage() : null,
                        proto.hasSource() ? proto.getSource() : null,
                        metadata,
                        flowId,
                        origin);
        validateHeader(header, captureFlow, hasFlowId, hasFlowOrigin, metadataBytes);
        return header;
    }

    private static void validateHeader(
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

    private static void validateMetadataSize(int metadataBytes) {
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

    private static void validateEncodingStrings(Header header) {
        requireEncodableString(header.correlationId());
        requireEncodableString(header.deadline());
        requireEncodableString(header.topic());
        requireEncodableString(header.errorCode());
        requireEncodableString(header.errorMessage());
        requireEncodableString(header.source());
        requireEncodableString(header.flowId());
        for (var entry : header.metadata().entrySet()) {
            requireWellFormedUtf16(entry.getKey());
            requireWellFormedUtf16(entry.getValue());
        }
    }

    private static void requireEncodableString(String value) {
        requireString("header", value);
        requireWellFormedUtf16(value);
    }

    private static void requireWellFormedUtf16(String value) {
        if (value == null) return;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (++i >= value.length() || !Character.isLowSurrogate(value.charAt(i)))
                    throw protocolError("ZLink envelope string must be valid UTF-8", null);
            } else if (Character.isLowSurrogate(c)) {
                throw protocolError("ZLink envelope string must be valid UTF-8", null);
            }
        }
    }

    private static void validateFlowPair(String flowId, ZLinkFlowOrigin flowOrigin) {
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

    private static Header correlationCandidate(ChannelHeader proto) {
        String correlationId = proto.hasCorrelationId() ? proto.getCorrelationId() : null;
        var candidate =
                new Header(
                        proto.getKindValue(),
                        proto.getChannelName(),
                        proto.getMessageName(),
                        proto.getContentType(),
                        correlationId,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        return candidate.canCorrelateReply() ? candidate : null;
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
