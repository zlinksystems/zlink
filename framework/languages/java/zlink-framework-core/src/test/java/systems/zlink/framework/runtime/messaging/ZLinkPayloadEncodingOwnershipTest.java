package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.contracts.messaging.MessageTesting.assertConsumed;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.messaging.ZLinkOwnedMessageSerializer;

final class ZLinkPayloadEncodingOwnershipTest {
    private static final String CONTENT_TYPE = "application/x-owned-test";

    @Test
    void receivedBytesKeepTheirContentTypeAndLegacyMessagesUseTheConfiguredDefault() {
        var codecs = new ZLinkCodecRegistration();
        var serializer = codecs.serializerWithFallback(new ZLinkJsonMessageSerializer());
        var bytes = ZLinkEncodedPayload.from(new byte[0]);
        var received = ZLinkReceivedPayload.fromEncoded(bytes, serializer, CONTENT_TYPE);
        var old = ZLinkMessage.fromEncoded(bytes, serializer);

        var forwarded = ZLinkPayloadEncoding.encode(serializer, received);
        try (var parts = forwarded.payload()) {
            assertEquals(CONTENT_TYPE, forwarded.contentType());
            assertEquals(0, parts.getFirst().size());
        }
        var legacy = ZLinkPayloadEncoding.encode(serializer, old);
        try (var parts = legacy.payload()) {
            assertEquals("application/json", legacy.contentType());
            assertEquals(0, parts.getFirst().size());
        }
    }

    @Test
    void registeredCodecTransfersItsOutputWithoutEncodedPayloadCopies() {
        var codec = new OwnedCodec();
        var registration = new ZLinkCodecRegistration();
        registration.addSerializer(CONTENT_TYPE, codec, type -> type == String.class);
        var serializer = registration.serializerWithFallback(new ZLinkJsonMessageSerializer());
        var encoded = ZLinkPayloadEncoding.encode(serializer, "payload", CONTENT_TYPE);
        try (var payload = encoded.payload()) {
            Message message = payload.getFirst();
            assertSame(codec.output, message);
            assertEquals("payload", message.toUtf8String());
            assertEquals(1, codec.serializations);
        }
    }

    @Test
    void replyTypeSelectionBorrowsTheBindingPart() {
        var codec = new OwnedCodec();
        var registration = new ZLinkCodecRegistration();
        registration.addSerializer(CONTENT_TYPE, codec, type -> type == String.class);
        var serializer = registration.serializerWithFallback(new ZLinkJsonMessageSerializer());
        try (Message message = Message.from("reply")) {
            assertEquals(
                    "reply",
                    ZLinkMessagePayloads.deserialize(
                            serializer, message.dataBuffer(), String.class));
            assertEquals("reply", message.toUtf8String());
        }
    }

    @Test
    void failedEnvelopeConstructionReleasesCodecOutput() {
        var codec = new OwnedCodec();
        assertThrows(
                NullPointerException.class,
                () -> ZLinkPayloadEncoding.encode(codec, "payload", null));
        assertConsumed(codec.output);
    }

    private static final class OwnedCodec
            implements ZLinkMessageSerializer, ZLinkOwnedMessageSerializer {
        private Message output;
        private int serializations;

        @Override
        public Message serializeOwned(Object value) {
            serializations++;
            output = Message.from(value.toString());
            return output;
        }

        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            throw new AssertionError("runtime must transfer codec output directly");
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new AssertionError("send encoding must not deserialize");
        }

        @Override
        public <T> T deserializeBorrowed(java.nio.ByteBuffer payload, Class<T> type) {
            return type.cast(java.nio.charset.StandardCharsets.UTF_8.decode(payload).toString());
        }
    }
}
