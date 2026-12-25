/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies codec selection by wire content type and local accepted journal content-type forwarding.
 */
final class ZLinkCreationContentTypeTest {
    private static final String FIRST = "application/x-first";
    private static final String FALLBACK = "application/x-fallback";
    private static final String CUSTOM_STREAM = "application/x-app-stream";

    @Test
    void receivedContentTypeSelectsMatchingCodecRatherThanFallback() {
        var first = new RecordingSerializer("first:");
        var fallback = new RecordingSerializer("fallback:");
        var registration = new ZLinkCodecRegistration();
        registration.addSerializer(FIRST, first, type -> type == Sample.class);
        registration.addSerializer(FALLBACK, fallback);
        var composite = registration.serializerWithFallback(new ZLinkJsonMessageSerializer());

        var selected = ZLinkCodecRegistration.serializerForReceivedContentType(composite, FIRST);
        var message =
                ZLinkReceivedPayload.fromEncoded(
                        ZLinkEncodedPayload.from("first:hello".getBytes(StandardCharsets.UTF_8)),
                        selected,
                        FIRST);

        assertEquals(new Sample("hello"), message.decode(Sample.class));
        assertEquals(1, first.deserializations.get());
        assertEquals(0, fallback.deserializations.get());

        var encoded = ZLinkPayloadEncoding.encode(composite, message);
        try (var ignored = encoded.payload()) {
            assertEquals(FIRST, encoded.contentType());
        }

        var error =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () ->
                                ZLinkCodecRegistration.serializerForReceivedContentType(
                                        composite, "application/x-unknown"));
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, error.kind());
        assertInstanceOf(ZLinkFrameworkException.class, error);
    }

    @Test
    void localAcceptedActorJournalForwardsTheStreamHeaderContentType() {
        var recorded = new AtomicReference<String>();
        var node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, args) -> {
                                    if (method.getName()
                                            .equals("encodeLocalSessionActorAccepted")) {
                                        recorded.set((String) args[7]);
                                        return null;
                                    }
                                    if (method.getName().equals("routingId")) {
                                        return RoutingId.from("local-journal-node");
                                    }
                                    if (method.getName().equals("close")) {
                                        return null;
                                    }
                                    throw new AssertionError("unexpected call: " + method);
                                });
        var codecs = new ZLinkCodecRegistration();
        codecs.addStreamCodec(CUSTOM_STREAM, ZLinkStreamCodec.MESSAGE_PACK);
        var runtime =
                new ZLinkActorRuntime(
                        node,
                        Map.of(),
                        Duration.ofSeconds(5),
                        codecs.serializerWithFallback(new ZLinkJsonMessageSerializer()));
        var actor = new ZLinkBackendActorRef(RoutingId.from("local-journal-node"), "actor-1", 1);
        try (Message payload = Message.from(new byte[] {1, 2, 3})) {
            runtime.encodeLocalSessionActorAccepted(
                    actor, actor.nodeRid(), null, 0, 0, header(ZLinkStreamCodec.PROTOBUF), payload);
            assertEquals("application/x-protobuf", recorded.get());

            runtime.encodeLocalSessionActorAccepted(
                    actor, actor.nodeRid(), null, 0, 0, header(ZLinkStreamCodec.JSON), payload);
            assertEquals("application/json", recorded.get());

            runtime.encodeLocalSessionActorAccepted(
                    actor, actor.nodeRid(), null, 0, 0, header(ZLinkStreamCodec.RAW), payload);
            assertEquals("application/octet-stream", recorded.get());

            runtime.encodeLocalSessionActorAccepted(
                    actor,
                    actor.nodeRid(),
                    null,
                    0,
                    0,
                    header(ZLinkStreamCodec.MESSAGE_PACK),
                    payload);
            assertEquals(CUSTOM_STREAM, recorded.get());
        } finally {
            runtime.closeAsync().toCompletableFuture().join();
        }
    }

    private static ZLinkStreamHeader header(ZLinkStreamCodec codec) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.SEND,
                codec,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                Optional.empty(),
                "Packet",
                Map.of());
    }

    private record Sample(String value) {}

    private static final class RecordingSerializer implements ZLinkMessageSerializer {
        private final String prefix;
        private final AtomicInteger deserializations = new AtomicInteger();

        private RecordingSerializer(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from(
                    (prefix + ((Sample) value).value()).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            deserializations.incrementAndGet();
            String text = new String(payload.bytes(), StandardCharsets.UTF_8);
            if (!text.startsWith(prefix)) {
                throw new IllegalArgumentException("Expected prefix " + prefix + ", got " + text);
            }
            return type.cast(new Sample(text.substring(prefix.length())));
        }
    }
}
