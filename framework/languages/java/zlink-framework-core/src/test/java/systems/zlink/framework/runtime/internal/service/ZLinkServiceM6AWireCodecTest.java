package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.service.ZLinkServiceReplyValidationFixture.validTerminalFailure;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;
import static zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

final class ZLinkServiceM6AWireCodecTest {
    private final ZLinkServiceM6AWireCodec codec = new ZLinkServiceM6AWireCodec();

    @org.junit.jupiter.api.RepeatedTest(100)
    void channelRequestsReusePreparedV2Names() {
        codec.prepareChannelNames(List.of("orders", "한글"));
        var channelName = codec.channelNameBytes("한글");
        for (long correlation = 1; correlation <= 10; correlation++) {
            var head =
                    ZLinkRouteMeshApplicationWire.channel(
                            codec.channelNameBytes("한글"), correlation);
            org.junit.jupiter.api.Assertions.assertSame(
                    channelName, head.getChannelRequest().getChannelNameBytes());
            var decoded = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(head.toByteArray()));
            ZLinkServiceM6AWireCodec.validatePayload(decoded, 1, ServiceWireValidator.NO_CONTEXT);
            assertEquals("한글", decoded.getChannelRequest().getChannelName());
            assertEquals(correlation, decoded.getChannelRequest().getCorrelation());
        }
        assertTrue(codec.hasPreparedChannelName("orders"));
        assertTrue(codec.hasPreparedChannelName("한글"));
        codec.prepareChannelNames(List.of("한글", "updated"));
        org.junit.jupiter.api.Assertions.assertSame(channelName, codec.channelNameBytes("한글"));
        assertFalse(codec.hasPreparedChannelName("orders"));
        assertTrue(codec.hasPreparedChannelName("updated"));
        assertThrows(
                IllegalArgumentException.class,
                () -> codec.prepareChannelNames(List.of("invalid\0name")));
        assertTrue(
                codec.hasPreparedChannelName("updated"),
                "failed preparation leaves the snapshot intact");
    }

    @org.junit.jupiter.api.RepeatedTest(100)
    void replyReadsTheBindingBufferWithoutChangingItsBounds() {
        int operationKind = ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE;
        byte[] head =
                ZLinkServiceM6AWireCodec.encodeGenericReply(
                        Long.MAX_VALUE, 104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE);
        var storage = ByteBuffer.allocateDirect(head.length + 6);
        storage.position(3).put(head).flip().position(3);
        var received = storage.asReadOnlyBuffer().order(java.nio.ByteOrder.LITTLE_ENDIAN);
        int position = received.position();
        int limit = received.limit();
        var reply = ZLinkServiceM6AWireCodec.readReply(received, operationKind);
        assertEquals(
                new ZLinkServiceM6AWireCodec.Reply(
                        Long.MAX_VALUE, 104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE),
                ZLinkServiceM6AWireCodec.replyStatus(reply));
        assertEquals(position, received.position());
        assertEquals(limit, received.limit());
        for (int length = 0; length < head.length; length++) {
            var truncated = received.slice().limit(length);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ZLinkServiceM6AWireCodec.readReply(truncated, operationKind));
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                Long.MIN_VALUE,
                                104,
                                FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE));
        storage.put(3, (byte) 0);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceM6AWireCodec.readReply(received, operationKind));
        assertEquals(position, received.position());
    }

    @Test
    void textDecodeAcceptsCanonicalUnicodeAndRejectsMalformedUtf8() {
        for (String name : List.of("event", "한글", "\uD83D\uDE00", "\uFFFD")) {
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            name, "application/json", new byte[0]);
            assertEquals(
                    name,
                    codec.decodeApplicationPayload(codec.encodeApplicationPayload(payload))
                            .packetName());
        }
        for (String hex : List.of("00", "80", "c080", "eda080", "f4908080", "e282")) {
            byte[] malformed = HexFormat.of().parseHex(hex);
            byte[] frame =
                    codec.encodeApplicationPayload(
                            new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                    "x".repeat(malformed.length), "application/json", new byte[0]));
            int packetOffset = Byte.BYTES + Integer.BYTES + Byte.BYTES;
            System.arraycopy(malformed, 0, frame, packetOffset, malformed.length);
            assertThrows(
                    ZLinkServiceWireException.class,
                    () -> codec.decodeApplicationPayload(frame),
                    hex);
        }
    }

    @Test
    void admissionRoundTripsAllM6ACommandsAndDescriptorFields() {
        var source = RoutingId.from("node-a");
        var descriptor = descriptor(source);

        for (int command :
                List.of(
                        ServiceRecord.HELLO_FIELD_NUMBER,
                        ServiceRecord.ADMIT_FIELD_NUMBER,
                        ServiceRecord.UPDATE_FIELD_NUMBER)) {
            assertEquals(
                    descriptor,
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            codec, codec.encodeAdmission(command, descriptor), command, source));
        }
        var reject =
                ZLinkServiceM6AWireCodec.parseRecord(
                        ByteBuffer.wrap(
                                codec.encodeReject(
                                        ServiceWireV1.RejectReason.REJECT_REASON_RESOURCE_LIMIT)));
        assertEquals(13, reject.getReject().getReasonValue());
    }

    @Test
    void nodeAndChannelHeadsMatchTheV2FieldLayout() {
        String multipartDescriptor =
                "380a175a4c696e6b4672616d65776f726b4d756c746970617274"
                        + "121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274";
        var records =
                List.of(
                        ZLinkRouteMeshApplicationWire.node(
                                null, MetadataFrame.getDefaultInstance()),
                        ZLinkRouteMeshApplicationWire.node(41L, MetadataFrame.getDefaultInstance()),
                        ZLinkRouteMeshApplicationWire.channel(
                                com.google.protobuf.ByteString.copyFromUtf8("orders"), null),
                        ZLinkRouteMeshApplicationWire.channel(
                                com.google.protobuf.ByteString.copyFromUtf8("orders"), 42L));
        var prefixes =
                List.of(
                        "82013a12",
                        "8a013c08291a",
                        "9201420a066f726465727312",
                        "9a0144082a12066f72646572731a");
        for (int index = 0; index < records.size(); index++) {
            var record = records.get(index);
            byte[] expected = hex(prefixes.get(index) + multipartDescriptor);
            ZLinkServiceM6AWireCodec.validatePayload(record, 1, ServiceWireValidator.NO_CONTEXT);
            assertArrayEquals(expected, record.toByteArray());
            assertEquals(record, ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(expected)));
        }

        for (long invalid : new long[] {0, Long.MIN_VALUE}) {
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkServiceM6AWireCodec.validatePayload(
                                    ZLinkRouteMeshApplicationWire.node(
                                            invalid, MetadataFrame.getDefaultInstance()),
                                    1,
                                    ServiceWireValidator.NO_CONTEXT));
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkServiceM6AWireCodec.validatePayload(
                                    ZLinkRouteMeshApplicationWire.channel(
                                            com.google.protobuf.ByteString.copyFromUtf8("orders"),
                                            invalid),
                                    1,
                                    ServiceWireValidator.NO_CONTEXT));
        }
    }

    @Test
    void channelRequestRejectsTrailingByteAtIngressDecode() {
        byte[] head =
                hex(
                        "9a0144082a12066f72646572731a380a175a4c696e6b4672616d65776f726b4d756c746970617274"
                                + "121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274");
        var request = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(head));
        ZLinkServiceM6AWireCodec.validatePayload(request, 1, ServiceWireValidator.NO_CONTEXT);
        assertEquals(42L, request.getChannelRequest().getCorrelation());
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.parseRecord(
                                ByteBuffer.wrap(
                                        ZLinkWireFiles.serviceRecord(withTrailingByte(head)))));
    }

    @Test
    void retainedMultipartPartsOutliveTheReceivedMessage() {
        byte[] expected = new byte[512];
        Arrays.fill(expected, (byte) 0x5a);
        try (var payload = Message.from(expected);
                var received = ZLinkServiceM6AWireCodec.encodeMultipartPayload(List.of(payload));
                var retained = received.copy()) {
            try (var parts =
                    ZLinkRouteMeshApplicationWire.ownedParts(
                            ZLinkServiceM6AWireCodec.multipartDescriptor(), retained)) {
                received.close();
                assertArrayEquals(expected, parts.getFirst().toByteArray());
                assertEquals(1, retained.refCount());
            }
            assertEquals(0, retained.refCount());
        }
        try (var malformed = Message.from(new byte[] {0})) {
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkRouteMeshApplicationWire.ownedParts(
                                    ZLinkServiceM6AWireCodec.multipartDescriptor(), malformed));
            assertEquals(0, malformed.refCount());
        }
    }

    @Test
    void genericReplyHeadsMatchTheV2FieldLayout() {
        var success = ZLinkWireFiles.serviceRecord(hex("a201080807100122024200"));
        var missing = ZLinkWireFiles.serviceRecord(hex("a2010a08081067180f22024200"));
        int nodeRequest = ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE;
        assertArrayEquals(
                success,
                ZLinkServiceM6AWireCodec.encodeGenericReply(
                        7, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE));
        assertArrayEquals(
                missing,
                ZLinkServiceM6AWireCodec.encodeGenericReply(
                        8, 102, FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE));
        assertEquals(
                new ZLinkServiceM6AWireCodec.Reply(7, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE),
                ZLinkServiceM6AWireCodec.replyStatus(
                        ZLinkServiceM6AWireCodec.readReply(ByteBuffer.wrap(success), nodeRequest)));
        assertEquals(
                new ZLinkServiceM6AWireCodec.Reply(
                        8, 102, FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE),
                ZLinkServiceM6AWireCodec.replyStatus(
                        ZLinkServiceM6AWireCodec.readReply(ByteBuffer.wrap(missing), nodeRequest)));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.readReply(
                                ByteBuffer.wrap(withTrailingByte(success)), nodeRequest));
    }

    @Test
    void applicationPayloadRoundTripsWithItsDescriptor() {
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "OrderPlaced", "application/zlink-framework-json-v1", new byte[] {1, 2, 3});
        var decoded = codec.decodeApplicationPayload(codec.encodeApplicationPayload(payload));
        assertEquals(payload.packetName(), decoded.packetName());
        assertEquals(payload.contentType(), decoded.contentType());
        assertArrayEquals(payload.payload(), decoded.payload());
    }

    @Test
    void frameworkMultipartPreservesPreOptimizationWireBytes() {
        // Independent fixed-layout oracle, including the complete application
        // frame. Keep this independent of the production Writer and decoder.
        for (int size : new int[] {0, 1, 1024, 4096}) {
            byte[] body = new byte[size];
            for (int index = 0; index < size; index++) {
                body[index] = (byte) (index * 31 + 7);
            }
            byte[] header = hex("007fff80ff");
            var multipart = java.nio.ByteBuffer.allocate(4 + 4 + header.length + 4 + size);
            multipart.putInt(2).putInt(header.length).put(header).putInt(size).put(body);
            byte[] packet =
                    "ZLinkFrameworkMultipart".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] content =
                    "application/x-zlink-multipart"
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            int length = 1 + packet.length + 1 + content.length + 4 + multipart.capacity();
            var frame = java.nio.ByteBuffer.allocate(5 + length);
            frame.put((byte) 1)
                    .putInt(length)
                    .put((byte) packet.length)
                    .put(packet)
                    .put((byte) content.length)
                    .put(content)
                    .putInt(multipart.capacity())
                    .put(multipart.array());
            try (Message first = Message.from(header);
                    Message second = Message.from(body)) {
                var encoded = codec.encodeFrameworkMultipart(List.of(first, second));
                assertArrayEquals(multipart.array(), encoded.payload(), "payload size " + size);
                assertArrayEquals(
                        frame.array(),
                        codec.encodeApplicationPayload(encoded),
                        "complete frame size " + size);
                assertArrayEquals(
                        multipart.array(),
                        ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(
                                List.of(first, second)),
                        "direct payload size " + size);
                try (Message nativePayload =
                        ZLinkServiceM6AWireCodec.encodeMultipartPayload(List.of(first, second))) {
                    assertTrue(nativePayload.dataBuffer().isDirect());
                    assertArrayEquals(
                            multipart.array(),
                            nativePayload.toByteArray(),
                            "native payload size " + size);
                }
                assertArrayEquals(header, first.toByteArray());
                assertArrayEquals(body, second.toByteArray());
            }
        }
    }

    @Test
    void applicationPayloadByteArrayBoundariesRemainDefensive() {
        byte[] source = new byte[] {1, 2, 3};
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "packet", "application/json", source);
        source[0] = 9;
        byte[] exposed = payload.payload();
        exposed[1] = 9;
        assertArrayEquals(new byte[] {1, 2, 3}, payload.payload());

        byte[] frame = codec.encodeApplicationPayload(payload);
        var decoded = codec.decodeApplicationPayload(frame);
        Arrays.fill(frame, (byte) 0);
        assertEquals("packet", decoded.packetName());
        assertEquals("application/json", decoded.contentType());
        assertArrayEquals(new byte[] {1, 2, 3}, decoded.payload());
    }

    @Test
    void multipartViewBorrowsNativePayloadUntilDelayedDecodeOrFreeze() {
        byte[] body = new byte[4096];
        Arrays.fill(body, (byte) 0xa7);
        byte[] encoded;
        try (Message original = Message.from(body)) {
            encoded = ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(List.of(original));
        }
        List<Message> decoded;
        try (Message frame = Message.allocate(encoded.length + 11)) {
            var window = frame.mutableDataBuffer();
            window.position(7).put(encoded).position(7).limit(7 + encoded.length);
            try (var parts =
                    ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(
                            ZLinkServiceM6AWireCodec.multipartDescriptor(), window)) {
                assertEquals(7, window.position());
                assertEquals(7 + encoded.length, window.limit());

                // The view must observe changes before materialization or re-encoding.
                window.put(window.limit() - 1, (byte) 0x36);
                encoded[encoded.length - 1] = 0x36;
                body[body.length - 1] = 0x36;
                assertArrayEquals(
                        encoded, ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(parts));
                assertArrayEquals(
                        encoded, ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(parts));
                decoded = parts.detachAll();
                assertEquals(7, window.position());
            }
        }
        try {
            assertEquals(1, decoded.size());
            assertArrayEquals(body, decoded.getFirst().toByteArray());
        } finally {
            Message.closeAll(decoded);
        }
    }

    @Test
    void applicationPayloadNativeViewPreservesOuterFrameValidation() {
        byte[] frame =
                codec.encodeApplicationPayload(
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                "packet", "application/json", new byte[] {1, 2, 3}));
        for (int size = 0; size < frame.length; size++) {
            var truncated = java.nio.ByteBuffer.wrap(Arrays.copyOf(frame, size));
            assertThrows(
                    ZLinkServiceWireException.class,
                    () -> codec.decodeApplicationPayload(truncated));
            assertEquals(0, truncated.position());
        }
        java.nio.ByteBuffer.wrap(frame).putInt(frame.length - 7, Integer.MAX_VALUE);
        assertThrows(
                ZLinkServiceWireException.class,
                () -> codec.decodeApplicationPayload(java.nio.ByteBuffer.wrap(frame)));
    }

    @Test
    void nativeMultipartDecodeBorrowsInputAndReturnsIndependentlyOwnedParts() {
        byte[] body = new byte[4096];
        Arrays.fill(body, (byte) 0xa7);
        List<Message> decoded;
        try (Message header = Message.from(new byte[] {0, 127, -1});
                Message payload = Message.from(body);
                Message frame =
                        ZLinkServiceM6AWireCodec.encodeMultipartPayload(List.of(header, payload))) {
            var view = frame.dataBuffer();
            int position = view.position();
            int limit = view.limit();
            try (var parts =
                    ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(
                            ZLinkServiceM6AWireCodec.multipartDescriptor(), view)) {
                decoded = parts.detachAll();
            }
            assertEquals(position, view.position());
            assertEquals(limit, view.limit());
        }
        try {
            assertArrayEquals(new byte[] {0, 127, -1}, decoded.getFirst().toByteArray());
            assertArrayEquals(body, decoded.get(1).toByteArray());
        } finally {
            Message.closeAll(decoded);
        }
    }

    @Test
    void directMultipartDecodeRejectsTruncationAndInvalidPartLengths() {
        byte[] frame;
        try (Message part = Message.from(new byte[] {1, 2, 3})) {
            frame = ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(List.of(part));
        }
        for (int size = 0; size < frame.length; size++) {
            var truncated = java.nio.ByteBuffer.wrap(Arrays.copyOf(frame, size));
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(
                                    ZLinkServiceM6AWireCodec.multipartDescriptor(), truncated));
            assertEquals(0, truncated.position());
        }
        // The final part's length starts immediately before its three bytes.
        java.nio.ByteBuffer.wrap(frame).putInt(frame.length - 7, Integer.MAX_VALUE);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(
                                ZLinkServiceM6AWireCodec.multipartDescriptor(),
                                ByteBuffer.wrap(frame)));
    }

    @Test
    void frameworkMultipartMatchesCanonicalProfileFixture() {
        try (Message first = Message.from(new byte[] {1, 2});
                Message second = Message.from(new byte[] {(byte) 0xaa, (byte) 0xbb, (byte) 0xcc})) {
            var payload = codec.encodeFrameworkMultipart(List.of(first, second));
            assertEquals("ZLinkFrameworkMultipart", payload.packetName());
            assertEquals("application/x-zlink-multipart", payload.contentType());
            assertArrayEquals(hex("0000000200000002010200000003aabbcc"), payload.payload());

            List<Message> decoded =
                    codec.decodeFrameworkMultipart(
                            codec.decodeApplicationPayload(
                                    codec.encodeApplicationPayload(payload)));
            try {
                assertEquals(2, decoded.size());
                assertArrayEquals(new byte[] {1, 2}, decoded.get(0).toByteArray());
                assertArrayEquals(
                        new byte[] {(byte) 0xaa, (byte) 0xbb, (byte) 0xcc},
                        decoded.get(1).toByteArray());
            } finally {
                decoded.forEach(Message::close);
            }
        }
    }

    @Test
    void frameworkMultipartConsumesSharedGoldenFixture() throws Exception {
        JsonNode fixture =
                new ObjectMapper().readTree(Files.readString(sharedMultipartFixturePath()));
        JsonNode canonical = fixture.path("valid").get(0);
        var payload =
                codec.decodeApplicationPayload(
                        HexFormat.of().parseHex(canonical.path("encodedHex").asText()));
        List<Message> decoded = codec.decodeFrameworkMultipart(payload);
        try {
            JsonNode expectedParts = canonical.path("partsHex");
            assertEquals(expectedParts.size(), decoded.size());
            for (int index = 0; index < decoded.size(); index++) {
                assertArrayEquals(
                        HexFormat.of().parseHex(expectedParts.get(index).asText()),
                        decoded.get(index).toByteArray());
            }
        } finally {
            decoded.forEach(Message::close);
        }

        for (JsonNode invalid : fixture.path("invalid")) {
            byte[] encoded = HexFormat.of().parseHex(invalid.path("encodedHex").asText());
            assertThrows(
                    ZLinkServiceWireException.class,
                    () -> codec.decodeFrameworkMultipart(codec.decodeApplicationPayload(encoded)));
        }
    }

    @Test
    void frameworkMultipartRejectsMalformedProfilesBeforeUse() {
        var profile = "ZLinkFrameworkMultipart";
        var contentType = "application/x-zlink-multipart";
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeFrameworkMultipart(
                                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                        profile, contentType, new byte[] {0, 0, 0, 0})));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeFrameworkMultipart(
                                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                        profile, contentType, hex("000000010000000301"))));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeFrameworkMultipart(
                                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                        profile, contentType, hex("00000001000000000100"))));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeFrameworkMultipart(
                                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                        "event", contentType, new byte[] {1})));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeFrameworkMultipart(
                                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                        profile, "application/octet-stream", new byte[] {1})));
    }

    @Test
    void malformedAndNonCanonicalRecordsAreRejected() {
        byte[] admission =
                codec.encodeAdmission(
                        ServiceRecord.HELLO_FIELD_NUMBER, descriptor(RoutingId.from("node-a")));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeAdmission(
                                codec,
                                truncated(admission),
                                ServiceRecord.HELLO_FIELD_NUMBER,
                                RoutingId.from("node-a")));

        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeApplicationPayload(
                                withTrailingByte(
                                        codec.encodeApplicationPayload(
                                                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                                        "event",
                                                        "application/octet-stream",
                                                        new byte[] {1})))));
        byte[] invalidRejectReason =
                codec.encodeReject(
                        ServiceWireV1.RejectReason.REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED);
        invalidRejectReason[invalidRejectReason.length - 1] = 0;
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                ZLinkServiceM6AWireCodec.parseRecord(
                                        ByteBuffer.wrap(invalidRejectReason)),
                                0,
                                ServiceWireValidator.NO_CONTEXT));
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId source) {
        return descriptor(source, ZLinkServiceNodeDescriptor.State.SERVING);
    }

    private static ZLinkServiceNodeDescriptor descriptor(
            RoutingId source, ZLinkServiceNodeDescriptor.State state) {
        return new ZLinkServiceNodeDescriptor(
                "mesh",
                source,
                7,
                11,
                "tcp://127.0.0.1:3001",
                List.of(
                        new ZLinkServiceNodeDescriptor.Channel("chat", 50),
                        new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                state,
                "service-a",
                3,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY, "typed-json-v1"),
                ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                80,
                1000,
                100,
                4,
                2);
    }

    //  GOLDEN — service-wire-v1.schema.json `runtime-state` (u8) is
    //  preparing=0, serving=1, draining=2, stopped=3, error=4, with NO
    //  `retiring` value: it is a host-internal transition whose remote
    //  admission meaning is `draining`. C++ (runtime_state_wire) and Node
    //  (stateToWire) encode exactly these values. Deriving the wire value
    //  from the Java enum ordinal shifted every state by one, so a SERVING
    //  Java node advertised itself to every peer as `draining` and stayed
    //  out of the peer's ready-peer set forever. These vectors are the
    //  descriptor extension's TLV 1 payload byte.
    @Test
    void goldenRuntimeStatePinsTheSchemaWireValues() throws Exception {
        record Case(ZLinkServiceNodeDescriptor.State state, int wire) {}
        for (Case expected :
                List.of(
                        new Case(ZLinkServiceNodeDescriptor.State.PREPARING, 1),
                        new Case(ZLinkServiceNodeDescriptor.State.SERVING, 2),
                        new Case(ZLinkServiceNodeDescriptor.State.RETIRING, 3),
                        new Case(ZLinkServiceNodeDescriptor.State.DRAINING, 3),
                        new Case(ZLinkServiceNodeDescriptor.State.STOPPED, 4),
                        new Case(ZLinkServiceNodeDescriptor.State.ERROR, 5))) {
            var source = RoutingId.from("node-a");
            byte[] frame =
                    codec.encodeAdmission(
                            ServiceRecord.HELLO_FIELD_NUMBER, descriptor(source, expected.state()));
            var extension =
                    ServiceWireV1.ServiceRecord.parseFrom(
                                    ZLinkRecordCodec.decode(ByteBuffer.wrap(frame)).head())
                            .getHello()
                            .getAdmission()
                            .getCase1()
                            .getRouteMesh()
                            .getExtension();
            assertEquals(
                    expected.wire(),
                    extension.getRuntimeStateValue(),
                    "runtime state wire value for " + expected.state());
        }

        //  `retiring` is not a wire value: it never decodes back.
        var source = RoutingId.from("node-a");
        assertEquals(
                ZLinkServiceNodeDescriptor.State.DRAINING,
                ZLinkControlWireTestDecoder.decodeAdmission(
                                codec,
                                codec.encodeAdmission(
                                        ServiceRecord.HELLO_FIELD_NUMBER,
                                        descriptor(
                                                source, ZLinkServiceNodeDescriptor.State.RETIRING)),
                                ServiceRecord.HELLO_FIELD_NUMBER,
                                source)
                        .state());
    }

    //  spec 13 §7.1: the lifecycle generation is an OPAQUE CSPRNG equality
    //  token -- "which lifecycle is newer isn't judged by numeric
    //  magnitude". C++/Node/.NET carry the full unsigned 64-bit range, so
    //  about half of all peer-generated tokens have bit 63 set. Rejecting
    //  those made admission against a peer fail at random, about half the
    //  time, for the lifetime of that peer process.
    @Test
    void admissionAcceptsAnOpaqueLifecycleGenerationWithBit63Set() {
        var source = RoutingId.from("node-a");
        for (long generation :
                new long[] {
                    1L,
                    Long.MAX_VALUE,
                    Long.MIN_VALUE, // 0x8000000000000000
                    -1L, // 0xffffffffffffffff
                    0x9e3779b97f4a7c15L
                }) {
            var descriptor =
                    new ZLinkServiceNodeDescriptor(
                            "mesh",
                            source,
                            generation,
                            11,
                            "tcp://127.0.0.1:3001",
                            List.of(new ZLinkServiceNodeDescriptor.Channel("chat", 50)),
                            ZLinkServiceNodeDescriptor.State.SERVING,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            3,
                            List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                            ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                            80,
                            1000,
                            100,
                            4,
                            2);
            assertEquals(
                    descriptor,
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            codec,
                            codec.encodeAdmission(ServiceRecord.HELLO_FIELD_NUMBER, descriptor),
                            ServiceRecord.HELLO_FIELD_NUMBER,
                            source),
                    "lifecycle generation " + Long.toUnsignedString(generation));
        }
    }

    //  The descriptor's securityIdentity is the shared plaintext-transport
    //  placeholder every language encodes ("default"), never a routing id.
    //  A node that advertised its routing id here was rejected by every peer
    //  that fences an expected security identity.
    @Test
    void plaintextSecurityIdentityIsTheSharedCrossLanguagePlaceholder() {
        assertEquals("default", ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
    }

    @Test
    void terminalFailurePairsFollowTheSchemaIntegrityTable() {
        // The generated v2 rule accepts the exact typed pairs and rejects unknown codes.
        assertTrue(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_NOT_FOUND,
                        FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND_VALUE));
        assertTrue(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                        FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE));
        assertTrue(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_REJECTED,
                        FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE));
        assertTrue(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                        FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE));
        assertTrue(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_BUSY, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE));
        assertFalse(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                        FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE));
        assertFalse(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_NOT_FOUND,
                        FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE));
        assertFalse(
                validTerminalFailure(
                        REQUEST_TERMINAL_RESULT_BUSY,
                        FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE));
        assertFalse(validTerminalFailure(REQUEST_TERMINAL_RESULT_NOT_FOUND, 24));
        assertFalse(validTerminalFailure(REQUEST_TERMINAL_RESULT_NOT_FOUND, 99));
        //  The codec enforces the same rule on encode and decode.
        assertThrows(
                RuntimeException.class,
                () ->
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                1, 104, FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE));
        assertThrows(
                RuntimeException.class,
                () ->
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                1, 102, FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE));
    }

    @Test
    void malformedReplyHeaderThrowsIllegalArgumentForProtocolError() {
        //  The Instance Spot request completion converts any
        //  IllegalArgumentException (which every codec malformed-wire
        //  ZLinkServiceWireException derives from) into
        //  ZLinkFrameworkException(PROTOCOL_ERROR): a reply that can't be
        //  processed is a ProtocolError (spec 32-framework-error-model:91-92).
        //  This pins the inheritance that conversion relies on.
        assertTrue(
                IllegalArgumentException.class.isAssignableFrom(ZLinkServiceWireException.class));
        byte[] reply =
                ZLinkServiceM6AWireCodec.encodeGenericReply(
                        43, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
        ZLinkServiceWireException failure =
                assertThrows(
                        ZLinkServiceWireException.class,
                        () ->
                                ZLinkServiceM6AWireCodec.readReply(
                                        ByteBuffer.wrap(truncated(reply)),
                                        ServiceWireValidator.NO_CONTEXT));
        assertTrue(failure instanceof IllegalArgumentException);
    }

    private static byte[] truncated(byte[] value) {
        return Arrays.copyOf(value, value.length - 1);
    }

    private static byte[] withTrailingByte(byte[] value) {
        return Arrays.copyOf(value, value.length + 1);
    }

    private static byte[] hex(String value) {
        byte[] result = new byte[value.length() / 2];
        for (int index = 0; index < result.length; index++) {
            result[index] = (byte) Integer.parseInt(value.substring(index * 2, index * 2 + 2), 16);
        }
        return result;
    }

    private static Path sharedMultipartFixturePath() {
        return ZLinkWireFiles.golden("framework-multipart-v1.json");
    }
}
