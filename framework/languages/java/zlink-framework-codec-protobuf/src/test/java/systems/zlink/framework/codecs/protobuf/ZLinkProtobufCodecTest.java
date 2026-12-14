package systems.zlink.framework.codecs.protobuf;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.protobuf.StringValue;

import org.junit.jupiter.api.Test;

import systems.zlink.stream.connector.ZLinkStreamCodec;

final class ZLinkProtobufCodecTest {
    @Test
    void protobufStreamCodecKeepsConnectorPayloadOption() {
        StringValue original = StringValue.of("profile:42");
        var codec = ZLinkProtobufCodec.defaultCodec();
        var encoded = codec.encode("Profile", original);
        assertEquals(ZLinkStreamCodec.PROTOBUF, encoded.codec());
        StringValue decoded = codec.decode(encoded, StringValue.class);
        assertEquals(original, decoded);
    }
}
