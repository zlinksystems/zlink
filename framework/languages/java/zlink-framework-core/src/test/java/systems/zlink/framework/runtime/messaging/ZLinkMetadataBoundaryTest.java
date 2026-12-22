package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;

import zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader;
import zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry;
import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.Map;

final class ZLinkMetadataBoundaryTest {
    @Test
    void rejectsOverheadBeyondLimit() {
        check(Map.of("a", "x".repeat(505), "b", "y".repeat(505)), false);
    }

    @Test
    void acceptsExactly1024FieldBytes() {
        check(Map.of("k", "x".repeat(1015)), true);
    }

    @Test
    void rejects1025FieldBytes() {
        check(Map.of("k", "x".repeat(1016)), false);
    }

    private static void check(Map<String, String> metadata, boolean accepted) {
        var header =
                new ZLinkChannelEnvelope.Header(
                        3, "c", "m", "x", null, null, null, null, null, null, metadata, null, null);
        var proto =
                ChannelHeader.newBuilder()
                        .setKindValue(3)
                        .setChannelName("c")
                        .setMessageName("m")
                        .setContentType("x");
        var frame = ServiceWireV1.MetadataFrame.newBuilder();
        metadata.forEach(
                (key, value) -> {
                    proto.addMetadata(MetadataEntry.newBuilder().setKey(key).setValue(value));
                    frame.addItems(
                            ServiceWireV1.MetadataEntry.newBuilder().setKey(key).setValue(value));
                });
        byte[] wireRecord = nodeRecord(metadata);
        if (accepted) {
            ZLinkChannelEnvelope.encodeHeaderBytes(header);
            assertEquals(
                    metadata,
                    ZLinkChannelEnvelope.decodeHeader(
                                    ByteBuffer.wrap(proto.build().toByteArray()), false)
                            .metadata());
            assertEquals(frame.build(), ZLinkApplicationMetadata.copyOf(metadata).frame());
            assertNull(ServiceWireValidator.validate(frame.build()));
            assertEquals(metadata, ZLinkApplicationMetadata.values(frame.build()));
            assertEquals(metadata, ZLinkApplicationMetadata.values(decodeMetadata(wireRecord)));
        } else {
            assertProtocolError(() -> ZLinkChannelEnvelope.encodeHeaderBytes(header));
            assertProtocolError(
                    () ->
                            ZLinkChannelEnvelope.decodeHeader(
                                    ByteBuffer.wrap(proto.build().toByteArray()), false));
            assertThrows(IllegalArgumentException.class, () -> decodeMetadata(wireRecord));
            assertNotNull(ServiceWireValidator.validate(frame.build()));
        }
    }

    private static ServiceWireV1.MetadataFrame decodeMetadata(byte[] bytes) {
        var record =
                ZLinkServiceM6AWireCodec.decodeRecord(
                        ByteBuffer.wrap(
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        bytes, new byte[] {1})));
        return record.getNodeSend().getMetadata();
    }

    private static byte[] nodeRecord(Map<String, String> metadata) {
        var bytes = new java.io.ByteArrayOutputStream();
        try {
            var out = com.google.protobuf.CodedOutputStream.newInstance(bytes);
            var fields = new java.io.ByteArrayOutputStream();
            var frame = com.google.protobuf.CodedOutputStream.newInstance(fields);
            for (var key : metadata.keySet().stream().sorted().toList()) {
                var entryBytes = new java.io.ByteArrayOutputStream();
                var entry = com.google.protobuf.CodedOutputStream.newInstance(entryBytes);
                entry.writeString(1, key);
                entry.writeString(2, metadata.get(key));
                entry.flush();
                frame.writeByteArray(1, entryBytes.toByteArray());
            }
            frame.flush();
            var bodyBytes = new java.io.ByteArrayOutputStream();
            var body = com.google.protobuf.CodedOutputStream.newInstance(bodyBytes);
            body.writeByteArray(1, fields.toByteArray());
            body.writeByteArray(
                    2,
                    java.util.HexFormat.of()
                            .parseHex(
                                    "0a175a4c696e6b4672616d65776f726b4d756c746970617274"
                                            + "121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274"));
            body.flush();
            out.writeByteArray(16, bodyBytes.toByteArray());
            out.flush();
            return bytes.toByteArray();
        } catch (java.io.IOException failure) {
            throw new AssertionError(failure);
        }
    }

    private static void assertProtocolError(Executable call) {
        var error = assertThrows(ZLinkFrameworkException.class, call);
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, error.kind());
    }
}
