package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.InvalidProtocolBufferException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.LinkedHashMap;
import java.util.Map;

final class ZLinkApplicationMetadataTest {
    @Test
    void builderSnapshotsInputAndLastValueWins() {
        LinkedHashMap<String, String> source = new LinkedHashMap<>();
        source.put("trace-id", "first");
        ZLinkApplicationMetadata metadata =
                ZLinkApplicationMetadata.copyOf(source)
                        .with("trace-id", "last")
                        .withAll(Map.of("tenant", "blue"));

        source.put("trace-id", "mutated");

        Map<String, String> decoded = ZLinkApplicationMetadata.values(metadata.frame());
        assertEquals(Map.of("trace-id", "last", "tenant", "blue"), decoded);
        Assertions.assertSame(metadata.frame(), metadata.frame());
        assertThrows(UnsupportedOperationException.class, () -> decoded.put("late", "value"));
    }

    @Test
    void emptyEncodingIsReusableAndImmutableByConstruction() {
        var first = ZLinkApplicationMetadata.empty().frame();
        var second = ZLinkApplicationMetadata.empty().frame();

        assertEquals(0, first.getItemsCount());
        assertEquals(0, second.getItemsCount());
        Assertions.assertSame(first, second);
    }

    @Test
    void rejectsEmptyKeyOversizeAndMalformedFrames() {
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkApplicationMetadata.empty().with("", "value"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                ZLinkRouteMeshApplicationWire.node(
                                        null,
                                        ZLinkApplicationMetadata.copyOf(
                                                        Map.of("key", "x".repeat(1024)))
                                                .frame()),
                                1,
                                ServiceWireValidator.NO_CONTEXT));
        assertThrows(
                InvalidProtocolBufferException.class,
                () -> MetadataFrame.parseFrom(new byte[] {0x0a, 0x03, 0x0a, 0x01}));
        assertThrows(
                InvalidProtocolBufferException.class,
                () -> MetadataFrame.parseFrom(new byte[] {0x0a, 0x03, 0x0a, 0x01, 'k', 0x00}));
    }
}
