package systems.zlink.framework.runtime.messaging;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Direct protobuf v3 wire codec for {@code zlink.framework.channel.v1.ChannelHeader}.
 *
 * <p>Avoids intermediate generated {@code ChannelHeader}/{@code Builder}/{@code MetadataEntry}
 * objects and {@code CodedInputStream}/{@code CodedOutputStream} instances on the hot path while
 * preserving wire-byte and accept/reject parity with the generated schema.
 *
 * <p>Decoded string fields copy bytes out of the input buffer into owned {@link String} instances
 * so {@link Header} remains valid after the received native {@link ByteBuffer} is released or the
 * per-thread scratch array is reused.
 */
final class ZLinkChannelHeaderWireCodec {
    private static final int TAG_KIND = (1 << 3);
    private static final int TAG_CHANNEL_NAME = (2 << 3) | 2;
    private static final int TAG_MESSAGE_NAME = (3 << 3) | 2;
    private static final int TAG_CONTENT_TYPE = (4 << 3) | 2;
    private static final int TAG_CORRELATION_ID = (5 << 3) | 2;
    private static final int TAG_DEADLINE = (6 << 3) | 2;
    private static final int TAG_ERROR_CODE = (7 << 3) | 2;
    private static final int TAG_ERROR_MESSAGE = (8 << 3) | 2;
    private static final int TAG_FLOW_ID = (9 << 3) | 2;
    private static final int TAG_FLOW_ORIGIN = (10 << 3);
    private static final int TAG_SOURCE = (11 << 3) | 2;
    private static final int TAG_TOPIC = (12 << 3) | 2;
    private static final int TAG_METADATA = (13 << 3) | 2;

    private static final int TAG_META_KEY = (1 << 3) | 2;
    private static final int TAG_META_VALUE = (2 << 3) | 2;

    private static final int WIRETYPE_VARINT = 0;
    private static final int WIRETYPE_FIXED64 = 1;
    private static final int WIRETYPE_LENGTH_DELIMITED = 2;
    private static final int WIRETYPE_START_GROUP = 3;
    private static final int WIRETYPE_END_GROUP = 4;
    private static final int WIRETYPE_FIXED32 = 5;
    private static final int MAX_RECURSION_DEPTH = 100;

    static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] DEFAULT_CONTENT_TYPE_BYTES =
            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE.getBytes(StandardCharsets.US_ASCII);

    // Native header parts are direct buffers. Copying once into a per-thread heap byte[] avoids
    // per-call byte[] allocation on decode and lets encode write into a heap array before a single
    // bulk copy into the target direct ByteBuffer. Headers above the cap use a one-off array.
    private static final int RETAINED_SCRATCH_BYTES = 4096;
    private static final ThreadLocal<byte[]> SCRATCH = ThreadLocal.withInitial(() -> new byte[512]);

    private static final Comparator<String> UTF8_ORDER =
            (left, right) -> {
                int leftIndex = 0;
                int rightIndex = 0;
                while (leftIndex < left.length() && rightIndex < right.length()) {
                    int leftCodePoint = left.codePointAt(leftIndex);
                    int rightCodePoint = right.codePointAt(rightIndex);
                    if (leftCodePoint != rightCodePoint) {
                        return Integer.compare(leftCodePoint, rightCodePoint);
                    }
                    leftIndex += Character.charCount(leftCodePoint);
                    rightIndex += Character.charCount(rightCodePoint);
                }
                return Integer.compare(left.length() - leftIndex, right.length() - rightIndex);
            };

    private ZLinkChannelHeaderWireCodec() {}

    static byte[] encodeFixedFields(Header header) {
        int kind = header.kind();
        int channelLen = validatedUtf8Length(header.channelName());
        int messageLen = validatedUtf8Length(header.messageName());
        int contentLen = validatedUtf8Length(header.contentType());
        int size = 0;
        if (kind != 0) size += 1 + enumVarintSize(kind);
        if (channelLen != 0) size += 1 + varint32Size(channelLen) + channelLen;
        if (messageLen != 0) size += 1 + varint32Size(messageLen) + messageLen;
        if (contentLen != 0) size += 1 + varint32Size(contentLen) + contentLen;
        if (size == 0) return EMPTY_BYTES;

        byte[] out = new byte[size];
        int pos = 0;
        if (kind != 0) {
            out[pos++] = (byte) TAG_KIND;
            pos = writeEnumVarint(kind, out, pos);
        }
        if (channelLen != 0) {
            pos = writeStringField(TAG_CHANNEL_NAME, header.channelName(), channelLen, out, pos);
        }
        if (messageLen != 0) {
            pos = writeStringField(TAG_MESSAGE_NAME, header.messageName(), messageLen, out, pos);
        }
        if (contentLen != 0) {
            pos = writeStringField(TAG_CONTENT_TYPE, header.contentType(), contentLen, out, pos);
        }
        return out;
    }

    /**
     * Validates all encodable header constraints and returns the serialized byte size of the fields
     * that will be written after {@code prefix} (all fields when {@code includeFixedFields} is
     * true).
     */
    static int validateAndComputeSize(Header header, boolean includeFixedFields) {
        ZLinkChannelEnvelope.validateFlowPair(header.flowId(), header.flowOrigin());
        int size = 0;
        if (includeFixedFields) {
            int kind = header.kind();
            int channelLen = validatedUtf8Length(header.channelName());
            int messageLen = validatedUtf8Length(header.messageName());
            int contentLen = validatedUtf8Length(header.contentType());
            if (kind != 0) size += 1 + enumVarintSize(kind);
            if (channelLen != 0) size += 1 + varint32Size(channelLen) + channelLen;
            if (messageLen != 0) size += 1 + varint32Size(messageLen) + messageLen;
            if (contentLen != 0) size += 1 + varint32Size(contentLen) + contentLen;
        }
        if (header.correlationId() != null) {
            int len = validatedUtf8Length(header.correlationId());
            size += 1 + varint32Size(len) + len;
        }
        if (header.deadline() != null) {
            int len = validatedUtf8Length(header.deadline());
            size += 1 + varint32Size(len) + len;
        }
        if (header.errorCode() != null) {
            int len = validatedUtf8Length(header.errorCode());
            size += 1 + varint32Size(len) + len;
        }
        if (header.errorMessage() != null) {
            int len = validatedUtf8Length(header.errorMessage());
            size += 1 + varint32Size(len) + len;
        }
        if (header.flowId() != null) {
            int len = validatedUtf8Length(header.flowId());
            size += 1 + varint32Size(len) + len;
        }
        if (header.flowOrigin() != null) {
            size +=
                    1
                            + enumVarintSize(
                                    ZLinkChannelEnvelope.flowOriginWireValue(header.flowOrigin()));
        }
        if (header.source() != null) {
            int len = validatedUtf8Length(header.source());
            size += 1 + varint32Size(len) + len;
        }
        if (header.topic() != null) {
            int len = validatedUtf8Length(header.topic());
            size += 1 + varint32Size(len) + len;
        }
        Map<String, String> metadata = header.metadata();
        if (!metadata.isEmpty()) {
            int metadataBytes = 0;
            for (var entry : metadata.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                if (key.isEmpty()) {
                    throw protocolError("ZLink envelope metadata key is required", null);
                }
                int keyLen = validatedUtf8Length(key, "metadata key");
                int valLen = validatedUtf8Length(value, "metadata value");
                int entrySize = metadataEntrySize(keyLen, valLen);
                metadataBytes += 1 + varint32Size(entrySize) + entrySize;
            }
            ZLinkChannelEnvelope.validateMetadataSize(metadataBytes);
            size += metadataBytes;
        }
        return size;
    }

    static byte[] encodeBytes(byte[] prefix, Header header, int tailSize) {
        int totalSize = prefix.length + tailSize;
        if (totalSize == 0) return EMPTY_BYTES;
        byte[] out = new byte[totalSize];
        if (prefix.length > 0) {
            System.arraycopy(prefix, 0, out, 0, prefix.length);
        }
        if (tailSize > 0) {
            writeFields(header, prefix.length == 0, out, prefix.length);
        }
        return out;
    }

    static void writeToBuffer(byte[] prefix, Header header, int tailSize, ByteBuffer target) {
        int totalSize = prefix.length + tailSize;
        if (totalSize == 0) return;
        if (tailSize == 0) {
            target.put(prefix);
            return;
        }
        byte[] scratch = scratchFor(totalSize);
        if (prefix.length > 0) {
            System.arraycopy(prefix, 0, scratch, 0, prefix.length);
        }
        int end = writeFields(header, prefix.length == 0, scratch, prefix.length);
        target.put(scratch, 0, end);
    }

    static void writeDirect(byte[] prefix, Header header, int headBytes, ByteBuffer target) {
        writeToBuffer(prefix, header, headBytes - prefix.length, target);
    }

    private static int writeFields(Header header, boolean includeFixed, byte[] out, int pos) {
        if (includeFixed) {
            int kind = header.kind();
            if (kind != 0) {
                out[pos++] = (byte) TAG_KIND;
                pos = writeEnumVarint(kind, out, pos);
            }
            if (!header.channelName().isEmpty()) {
                pos = writeStringField(TAG_CHANNEL_NAME, header.channelName(), out, pos);
            }
            if (!header.messageName().isEmpty()) {
                pos = writeStringField(TAG_MESSAGE_NAME, header.messageName(), out, pos);
            }
            if (!header.contentType().isEmpty()) {
                pos = writeStringField(TAG_CONTENT_TYPE, header.contentType(), out, pos);
            }
        }
        if (header.correlationId() != null) {
            pos = writeStringField(TAG_CORRELATION_ID, header.correlationId(), out, pos);
        }
        if (header.deadline() != null) {
            pos = writeStringField(TAG_DEADLINE, header.deadline(), out, pos);
        }
        if (header.errorCode() != null) {
            pos = writeStringField(TAG_ERROR_CODE, header.errorCode(), out, pos);
        }
        if (header.errorMessage() != null) {
            pos = writeStringField(TAG_ERROR_MESSAGE, header.errorMessage(), out, pos);
        }
        if (header.flowId() != null) {
            pos = writeStringField(TAG_FLOW_ID, header.flowId(), out, pos);
        }
        if (header.flowOrigin() != null) {
            out[pos++] = (byte) TAG_FLOW_ORIGIN;
            pos =
                    writeEnumVarint(
                            ZLinkChannelEnvelope.flowOriginWireValue(header.flowOrigin()),
                            out,
                            pos);
        }
        if (header.source() != null) {
            pos = writeStringField(TAG_SOURCE, header.source(), out, pos);
        }
        if (header.topic() != null) {
            pos = writeStringField(TAG_TOPIC, header.topic(), out, pos);
        }
        Map<String, String> metadata = header.metadata();
        if (!metadata.isEmpty()) {
            if (metadata.size() == 1) {
                var entry = metadata.entrySet().iterator().next();
                pos = writeMetadataEntry(entry.getKey(), entry.getValue(), out, pos);
            } else {
                List<Map.Entry<String, String>> entries = new ArrayList<>(metadata.entrySet());
                entries.sort(Map.Entry.comparingByKey(UTF8_ORDER));
                for (int i = 0; i < entries.size(); i++) {
                    var entry = entries.get(i);
                    pos = writeMetadataEntry(entry.getKey(), entry.getValue(), out, pos);
                }
            }
        }
        return pos;
    }

    private static int writeMetadataEntry(String key, String value, byte[] out, int pos) {
        int keyLen = utf8LengthUnchecked(key);
        int valLen = utf8LengthUnchecked(value);
        int entrySize = metadataEntrySize(keyLen, valLen);
        out[pos++] = (byte) TAG_METADATA;
        pos = writeVarint32(entrySize, out, pos);
        if (keyLen != 0) {
            pos = writeStringField(TAG_META_KEY, key, keyLen, out, pos);
        }
        if (valLen != 0) {
            pos = writeStringField(TAG_META_VALUE, value, valLen, out, pos);
        }
        return pos;
    }

    private static int metadataEntrySize(int keyLen, int valLen) {
        int size = 0;
        if (keyLen != 0) size += 1 + varint32Size(keyLen) + keyLen;
        if (valLen != 0) size += 1 + varint32Size(valLen) + valLen;
        return size;
    }

    static Header decodeHeader(ByteBuffer bytes, boolean captureFlow, boolean consume) {
        int start = bytes == null ? 0 : bytes.position();
        byte[] buf;
        int pos;
        int limit;
        try {
            int length = bytes.remaining();
            if (bytes.hasArray()) {
                buf = bytes.array();
                pos = bytes.arrayOffset() + start;
                limit = pos + length;
            } else {
                buf = scratchFor(length);
                bytes.get(start, buf, 0, length);
                pos = 0;
                limit = length;
            }
        } catch (RuntimeException failure) {
            if (consume && bytes != null) bytes.position(start);
            if (failure instanceof ZLinkFrameworkException frameworkError) throw frameworkError;
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }

        // Stage 1: wire protobuf decode. Any wire syntax failure throws plain PROTOCOL_ERROR
        // (not HeaderDecodeException), matching generated ChannelHeader.parser().parseFrom(...).
        int kind = 0;
        String channelName = "";
        String messageName = "";
        String contentType = "";
        String correlationId = null;
        String deadline = null;
        String errorCode = null;
        String errorMessage = null;
        String flowId = null;
        int flowOriginWire = 0;
        boolean hasFlowOrigin = false;
        String source = null;
        String topic = null;
        String firstMetaKey = null;
        String firstMetaValue = null;
        HashMap<String, String> metadataMap = null;
        boolean duplicateMetadataKey = false;
        int metadataBytes = 0;

        try {
            while (pos < limit) {
                int tag;
                int b = buf[pos++];
                if (b >= 0) {
                    tag = b;
                } else {
                    long tagAndPos = readVarint32Slow(buf, pos - 1, limit);
                    tag = (int) tagAndPos;
                    pos = (int) (tagAndPos >>> 32);
                }
                if ((tag >>> 3) == 0) {
                    throw wireError("Protocol message contained an invalid tag (zero).");
                }
                switch (tag) {
                    case TAG_KIND -> {
                        long vAndPos = readVarint32(buf, pos, limit);
                        kind = (int) vAndPos;
                        pos = (int) (vAndPos >>> 32);
                    }
                    case TAG_CHANNEL_NAME -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        channelName = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_MESSAGE_NAME -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        messageName = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_CONTENT_TYPE -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        if (len == DEFAULT_CONTENT_TYPE_BYTES.length
                                && Arrays.equals(
                                        buf,
                                        strStart,
                                        strStart + len,
                                        DEFAULT_CONTENT_TYPE_BYTES,
                                        0,
                                        len)) {
                            contentType = ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE;
                        } else {
                            contentType = readStringStrictUtf8(buf, strStart, len);
                        }
                        pos = strStart + len;
                    }
                    case TAG_CORRELATION_ID -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        correlationId = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_DEADLINE -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        deadline = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_ERROR_CODE -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        errorCode = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_ERROR_MESSAGE -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        errorMessage = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_FLOW_ID -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        if (captureFlow) {
                            flowId = readStringStrictUtf8(buf, strStart, len);
                        } else {
                            validateStrictUtf8(buf, strStart, strStart + len);
                        }
                        pos = strStart + len;
                    }
                    case TAG_FLOW_ORIGIN -> {
                        long vAndPos = readVarint32(buf, pos, limit);
                        if (captureFlow) {
                            flowOriginWire = (int) vAndPos;
                            hasFlowOrigin = true;
                        }
                        pos = (int) (vAndPos >>> 32);
                    }
                    case TAG_SOURCE -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        source = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_TOPIC -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int len = (int) lenAndPos;
                        int strStart = (int) (lenAndPos >>> 32);
                        topic = readStringStrictUtf8(buf, strStart, len);
                        pos = strStart + len;
                    }
                    case TAG_METADATA -> {
                        long lenAndPos = readLength(buf, pos, limit);
                        int entryLen = (int) lenAndPos;
                        int entryStart = (int) (lenAndPos >>> 32);
                        int entryEnd = entryStart + entryLen;
                        String key = "";
                        int keyUtf8Len = 0;
                        String value = "";
                        int valueUtf8Len = 0;
                        int mPos = entryStart;
                        while (mPos < entryEnd) {
                            int mTag;
                            int mb = buf[mPos++];
                            if (mb >= 0) {
                                mTag = mb;
                            } else {
                                long mTagAndPos = readVarint32Slow(buf, mPos - 1, entryEnd);
                                mTag = (int) mTagAndPos;
                                mPos = (int) (mTagAndPos >>> 32);
                            }
                            if ((mTag >>> 3) == 0) {
                                throw wireError(
                                        "Protocol message contained an invalid tag (zero).");
                            }
                            switch (mTag) {
                                case TAG_META_KEY -> {
                                    long kAndPos = readLength(buf, mPos, entryEnd);
                                    keyUtf8Len = (int) kAndPos;
                                    int kStart = (int) (kAndPos >>> 32);
                                    key = readStringStrictUtf8(buf, kStart, keyUtf8Len);
                                    mPos = kStart + keyUtf8Len;
                                }
                                case TAG_META_VALUE -> {
                                    long vAndPos = readLength(buf, mPos, entryEnd);
                                    valueUtf8Len = (int) vAndPos;
                                    int vStart = (int) (vAndPos >>> 32);
                                    value = readStringStrictUtf8(buf, vStart, valueUtf8Len);
                                    mPos = vStart + valueUtf8Len;
                                }
                                default -> mPos = skipField(buf, mTag, mPos, entryEnd, 1);
                            }
                        }
                        int canonicalEntrySize = metadataEntrySize(keyUtf8Len, valueUtf8Len);
                        metadataBytes += 1 + varint32Size(canonicalEntrySize) + canonicalEntrySize;
                        if (firstMetaKey == null && metadataMap == null) {
                            firstMetaKey = key;
                            firstMetaValue = value;
                        } else if (metadataMap == null) {
                            if (firstMetaKey.equals(key)) {
                                duplicateMetadataKey = true;
                            } else {
                                metadataMap = HashMap.newHashMap(4);
                                metadataMap.put(firstMetaKey, firstMetaValue);
                                metadataMap.put(key, value);
                            }
                        } else if (metadataMap.putIfAbsent(key, value) != null) {
                            duplicateMetadataKey = true;
                        }
                        pos = entryEnd;
                    }
                    default -> pos = skipField(buf, tag, pos, limit, 0);
                }
            }
        } catch (ZLinkFrameworkException failure) {
            if (consume && bytes != null) bytes.position(start);
            throw failure;
        } catch (RuntimeException failure) {
            if (consume && bytes != null) bytes.position(start);
            throw protocolError("invalid ZLink envelope header: " + failure.getMessage(), failure);
        }

        // Stage 2: semantic validation. Failures carry correlationCandidate in
        // HeaderDecodeException.
        try {
            if (duplicateMetadataKey) {
                throw protocolError("duplicate envelope metadata key", null);
            }
            Map<String, String> metadata;
            if (metadataMap != null) {
                metadata = metadataMap;
            } else if (firstMetaKey != null) {
                metadata = Map.of(firstMetaKey, firstMetaValue);
            } else {
                metadata = Map.of();
            }
            boolean hasFlowId = captureFlow && flowId != null;
            ZLinkFlowOrigin origin =
                    hasFlowOrigin ? ZLinkChannelEnvelope.flowOriginFromWire(flowOriginWire) : null;
            Header header =
                    new Header(
                            kind,
                            channelName,
                            messageName,
                            contentType,
                            correlationId,
                            deadline,
                            topic,
                            errorCode,
                            errorMessage,
                            source,
                            metadata,
                            flowId,
                            origin);
            ZLinkChannelEnvelope.validateHeader(
                    header, captureFlow, hasFlowId, hasFlowOrigin, metadataBytes);
            if (consume && bytes != null) bytes.position(bytes.limit());
            return header;
        } catch (ZLinkFrameworkException failure) {
            if (consume && bytes != null) bytes.position(start);
            throw ZLinkChannelEnvelope.headerDecodeException(
                    correlationCandidate(
                            kind, channelName, messageName, contentType, correlationId),
                    failure);
        } catch (RuntimeException failure) {
            if (consume && bytes != null) bytes.position(start);
            throw ZLinkChannelEnvelope.headerDecodeException(
                    correlationCandidate(
                            kind, channelName, messageName, contentType, correlationId),
                    protocolError(
                            "invalid ZLink envelope header: " + failure.getMessage(), failure));
        }
    }

    private static Header correlationCandidate(
            int kind,
            String channelName,
            String messageName,
            String contentType,
            String correlationId) {
        var candidate =
                new Header(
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
        return candidate.canCorrelateReply() ? candidate : null;
    }

    private static byte[] scratchFor(int needed) {
        byte[] scratch = SCRATCH.get();
        if (scratch.length < needed) {
            scratch = new byte[needed];
            if (needed <= RETAINED_SCRATCH_BYTES) SCRATCH.set(scratch);
        }
        return scratch;
    }

    private static int validatedUtf8Length(String value) {
        return validatedUtf8Length(value, "header");
    }

    private static int validatedUtf8Length(String value, String field) {
        int len = value.length();
        int utf8 = len;
        for (int i = 0; i < len; i++) {
            char c = value.charAt(i);
            if (c == '\0') {
                throw protocolError("ZLink envelope " + field + " must not contain NUL", null);
            }
            if (c >= 0x80) {
                return validatedUtf8LengthSlow(value, field, i, utf8);
            }
        }
        return utf8;
    }

    private static int validatedUtf8LengthSlow(String value, String field, int start, int utf8) {
        int len = value.length();
        for (int i = start; i < len; i++) {
            char c = value.charAt(i);
            if (c == '\0') {
                throw protocolError("ZLink envelope " + field + " must not contain NUL", null);
            }
            if (c < 0x80) continue;
            if (c < 0x800) {
                utf8 += 1;
            } else if (Character.isHighSurrogate(c)) {
                if (++i >= len || !Character.isLowSurrogate(value.charAt(i))) {
                    throw protocolError("ZLink envelope string must be valid UTF-8", null);
                }
                utf8 += 2; // 2 UTF-16 chars -> 4 UTF-8 bytes (+2)
            } else if (Character.isLowSurrogate(c)) {
                throw protocolError("ZLink envelope string must be valid UTF-8", null);
            } else {
                utf8 += 2; // 1 UTF-16 char -> 3 UTF-8 bytes (+2)
            }
        }
        return utf8;
    }

    private static int utf8LengthUnchecked(String value) {
        int len = value.length();
        int i = 0;
        while (i < len && value.charAt(i) < 0x80) i++;
        if (i == len) return len;
        int utf8 = len;
        for (; i < len; i++) {
            char c = value.charAt(i);
            if (c < 0x80) continue;
            if (c < 0x800) {
                utf8 += 1;
            } else if (Character.isHighSurrogate(c)) {
                i++;
                utf8 += 2;
            } else {
                utf8 += 2;
            }
        }
        return utf8;
    }

    private static int writeStringField(int tag, String value, byte[] out, int pos) {
        int len = value.length();
        if (len < 128) {
            int p = pos + 2;
            for (int i = 0; i < len; i++) {
                char c = value.charAt(i);
                if (c >= 0x80) {
                    return writeStringField(tag, value, utf8LengthUnchecked(value), out, pos);
                }
                out[p++] = (byte) c;
            }
            out[pos] = (byte) tag;
            out[pos + 1] = (byte) len;
            return p;
        }
        return writeStringField(tag, value, utf8LengthUnchecked(value), out, pos);
    }

    private static int writeStringField(int tag, String value, int utf8Len, byte[] out, int pos) {
        out[pos++] = (byte) tag;
        pos = writeVarint32(utf8Len, out, pos);
        int len = value.length();
        int i = 0;
        while (i < len) {
            char c = value.charAt(i);
            if (c >= 0x80) break;
            out[pos++] = (byte) c;
            i++;
        }
        for (; i < len; i++) {
            char c = value.charAt(i);
            if (c < 0x80) {
                out[pos++] = (byte) c;
            } else if (c < 0x800) {
                out[pos++] = (byte) (0xC0 | (c >>> 6));
                out[pos++] = (byte) (0x80 | (c & 0x3F));
            } else if (Character.isHighSurrogate(c)) {
                int cp = Character.toCodePoint(c, value.charAt(++i));
                out[pos++] = (byte) (0xF0 | (cp >>> 18));
                out[pos++] = (byte) (0x80 | ((cp >>> 12) & 0x3F));
                out[pos++] = (byte) (0x80 | ((cp >>> 6) & 0x3F));
                out[pos++] = (byte) (0x80 | (cp & 0x3F));
            } else {
                out[pos++] = (byte) (0xE0 | (c >>> 12));
                out[pos++] = (byte) (0x80 | ((c >>> 6) & 0x3F));
                out[pos++] = (byte) (0x80 | (c & 0x3F));
            }
        }
        return pos;
    }

    private static int enumVarintSize(int value) {
        return value >= 0 ? varint32Size(value) : 10;
    }

    private static int varint32Size(int value) {
        if ((value & (~0 << 7)) == 0) return 1;
        if ((value & (~0 << 14)) == 0) return 2;
        if ((value & (~0 << 21)) == 0) return 3;
        if ((value & (~0 << 28)) == 0) return 4;
        return 5;
    }

    private static int writeEnumVarint(int value, byte[] out, int pos) {
        if (value >= 0) return writeVarint32(value, out, pos);
        long v = value;
        while ((v & ~0x7FL) != 0) {
            out[pos++] = (byte) (((int) v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out[pos++] = (byte) v;
        return pos;
    }

    private static int writeVarint32(int value, byte[] out, int pos) {
        while ((value & ~0x7F) != 0) {
            out[pos++] = (byte) ((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        out[pos++] = (byte) value;
        return pos;
    }

    private static long readVarint32(byte[] buf, int pos, int limit) {
        if (pos >= limit) throw wireError("Truncated protobuf varint");
        int b = buf[pos++];
        if (b >= 0) return ((long) pos << 32) | (b & 0xFFFFFFFFL);
        return readVarint32Slow(buf, pos - 1, limit);
    }

    private static long readVarint32Slow(byte[] buf, int pos, int limit) {
        int result = 0;
        int shift = 0;
        for (int count = 0; count < 10; count++) {
            if (pos >= limit) throw wireError("Truncated protobuf varint");
            byte b = buf[pos++];
            if (shift < 32) {
                result |= (b & 0x7F) << shift;
                shift += 7;
            }
            if (b >= 0) {
                return ((long) pos << 32) | (result & 0xFFFFFFFFL);
            }
        }
        throw wireError("CodedInputStream encountered a malformed varint.");
    }

    private static long readLength(byte[] buf, int pos, int limit) {
        if (pos >= limit) throw wireError("Truncated protobuf length");
        int len;
        int b = buf[pos++];
        if (b >= 0) {
            len = b;
        } else {
            long lenAndPos = readVarint32Slow(buf, pos - 1, limit);
            len = (int) lenAndPos;
            pos = (int) (lenAndPos >>> 32);
        }
        if (len < 0) {
            throw wireError(
                    "CodedInputStream encountered an embedded string or message which claimed to"
                            + " have negative size.");
        }
        if (len > limit - pos) {
            throw wireError("While parsing a protocol message, the input ended unexpectedly");
        }
        return ((long) pos << 32) | (len & 0xFFFFFFFFL);
    }

    private static String readStringStrictUtf8(byte[] buf, int pos, int len) {
        if (len == 0) return "";
        int end = pos + len;
        int i = pos;
        while (i < end && buf[i] >= 0) i++;
        if (i == end) {
            return new String(buf, pos, len, StandardCharsets.ISO_8859_1);
        }
        validateStrictUtf8Slow(buf, i, end);
        return new String(buf, pos, len, StandardCharsets.UTF_8);
    }

    private static void validateStrictUtf8(byte[] buf, int pos, int end) {
        int i = pos;
        while (i < end && buf[i] >= 0) i++;
        if (i < end) validateStrictUtf8Slow(buf, i, end);
    }

    private static void validateStrictUtf8Slow(byte[] buf, int i, int end) {
        while (i < end) {
            byte b1 = buf[i++];
            if (b1 >= 0) continue;
            if (b1 < (byte) 0xE0) {
                if (b1 < (byte) 0xC2 || i >= end) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
                if (buf[i++] > (byte) 0xBF) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
            } else if (b1 < (byte) 0xF0) {
                if (i + 1 >= end) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
                byte b2 = buf[i++];
                if (b2 > (byte) 0xBF
                        || (b1 == (byte) 0xE0 && b2 < (byte) 0xA0)
                        || (b1 == (byte) 0xED && b2 >= (byte) 0xA0)) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
                if (buf[i++] > (byte) 0xBF) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
            } else {
                if (i + 2 >= end || b1 > (byte) 0xF4) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
                byte b2 = buf[i++];
                if (b2 > (byte) 0xBF
                        || (b1 == (byte) 0xF0 && b2 < (byte) 0x90)
                        || (b1 == (byte) 0xF4 && b2 >= (byte) 0x90)) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
                if (buf[i++] > (byte) 0xBF || buf[i++] > (byte) 0xBF) {
                    throw wireError("Protocol message had invalid UTF-8.");
                }
            }
        }
    }

    private static int skipField(byte[] buf, int tag, int pos, int limit, int depth) {
        int wireType = tag & 0x7;
        return switch (wireType) {
            case WIRETYPE_VARINT -> (int) (readVarint32(buf, pos, limit) >>> 32);
            case WIRETYPE_FIXED64 -> {
                if (limit - pos < 8) throw wireError("Truncated protobuf fixed64");
                yield pos + 8;
            }
            case WIRETYPE_LENGTH_DELIMITED -> {
                long lenAndPos = readLength(buf, pos, limit);
                int len = (int) lenAndPos;
                int start = (int) (lenAndPos >>> 32);
                yield start + len;
            }
            case WIRETYPE_START_GROUP -> {
                if (depth >= MAX_RECURSION_DEPTH) {
                    throw wireError("Protocol message had too many levels of nesting.");
                }
                int expectedEndTag = (tag & ~0x7) | WIRETYPE_END_GROUP;
                while (true) {
                    if (pos >= limit) {
                        throw wireError(
                                "Protocol message end-group tag did not match expected tag.");
                    }
                    long nextTagAndPos = readVarint32(buf, pos, limit);
                    int nextTag = (int) nextTagAndPos;
                    pos = (int) (nextTagAndPos >>> 32);
                    if ((nextTag >>> 3) == 0) {
                        throw wireError("Protocol message contained an invalid tag (zero).");
                    }
                    if (nextTag == expectedEndTag) {
                        yield pos;
                    }
                    pos = skipField(buf, nextTag, pos, limit, depth + 1);
                }
            }
            case WIRETYPE_END_GROUP ->
                    throw wireError("Protocol message end-group tag did not match expected tag.");
            case WIRETYPE_FIXED32 -> {
                if (limit - pos < 4) throw wireError("Truncated protobuf fixed32");
                yield pos + 4;
            }
            default -> throw wireError("Protocol message tag had invalid wire type.");
        };
    }

    private static ZLinkFrameworkException wireError(String detail) {
        return protocolError("invalid ZLink envelope header: " + detail, null);
    }

    private static ZLinkFrameworkException protocolError(String message, Throwable cause) {
        return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, message, cause);
    }
}
