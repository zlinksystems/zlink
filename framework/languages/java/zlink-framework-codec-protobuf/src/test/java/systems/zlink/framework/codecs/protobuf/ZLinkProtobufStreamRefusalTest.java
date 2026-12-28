package systems.zlink.framework.codecs.protobuf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.StringValue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.stream.connector.ZLinkStreamErrorCode;
import systems.zlink.stream.connector.ZLinkStreamException;

import java.util.List;

final class ZLinkProtobufStreamRefusalTest {
    private static final ZLinkProtobufCodec CODEC = ZLinkProtobufCodec.defaultCodec();

    @Test
    void wholeProtobufMessagesRoundTrip() {
        StringValue original = StringValue.of("protobuf-value");
        var encoded = CODEC.encode("packet", original);
        try (var payload = encoded.payload()) {
            assertEquals(original, CODEC.decode(encoded, StringValue.class));
        }
    }

    @Test
    void nonProtobufValuesFailBeforeEncoding() {
        List<Object> values =
                List.of(new byte[] {0, -1, 67}, "text", new ObjectField("value"), List.of("value"));
        for (Object value : values) {
            ZLinkStreamException failure =
                    assertThrows(ZLinkStreamException.class, () -> CODEC.encode("packet", value));
            assertEquals(ZLinkStreamErrorCode.VALIDATION_FAILED, failure.errorCode());
        }
        try (Message message = Message.from(new byte[] {1, 2, 3})) {
            ZLinkStreamException failure =
                    assertThrows(ZLinkStreamException.class, () -> CODEC.encode("packet", message));
            assertEquals(ZLinkStreamErrorCode.VALIDATION_FAILED, failure.errorCode());
        }
    }

    @Test
    void protobufBytesCannotDecodeAsANonProtobufType() {
        var encoded = CODEC.encode("packet", StringValue.of("value"));
        try (var payload = encoded.payload()) {
            assertThrows(IllegalArgumentException.class, () -> CODEC.decode(encoded, String.class));
        }
    }

    private record ObjectField(String value) {}
}
