package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ClosedMessageIngressTest {
    @Test
    void payloadEncodingRejectsClosedMessagesAndKeepsLiveEmptyMessages() {
        Message closed = Message.from(new byte[0]);
        closed.close();
        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ZLinkPayloadEncoding.encodeMessage(
                                        new ZLinkJsonMessageSerializer(),
                                        closed,
                                        "application/json"));
        assertEquals("Message is closed.", failure.getMessage());

        try (Message empty = Message.from(new byte[0]);
                var encoded =
                        ZLinkPayloadEncoding.encodeMessage(
                                new ZLinkJsonMessageSerializer(), empty, "application/json")) {
            assertEquals(1, empty.refCount());
            assertEquals(1, encoded.size());
        }
    }

    @Test
    void serviceMultipartEncodingKeepsLiveEmptyMessages() {
        try (Message empty = Message.from(new byte[0])) {
            assertEquals(1, empty.refCount());
            ZLinkServiceM6AWireCodec.encodeFrameworkMultipartFrame(List.of(empty));
        }
    }

    @Test
    void streamFramingRejectsClosedMessagesBeforeReadingTheirBytes() {
        Message closed = Message.from("payload");
        closed.close();
        assertThrows(
                IllegalStateException.class,
                () ->
                        ZLinkJavaStreamFraming.frame(
                                new ZLinkStreamHeader("payload", Map.of(), Optional.empty()),
                                List.of(closed)));
    }

    @Test
    void actorAcceptedDispatchRejectsClosedMessagesBeforeEncoding() {
        var node =
                (ZLinkInternalSpotNode)
                        java.lang.reflect.Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("routingId")) {
                                        return RoutingId.from("closed-message-test-node");
                                    }
                                    throw new AssertionError(
                                            "unexpected call: " + method.getName());
                                });
        var runtime =
                new ZLinkActorRuntime(
                        node,
                        java.util.Map.of(),
                        Duration.ofSeconds(5),
                        new ZLinkJsonMessageSerializer());
        Message closed = Message.from(new byte[0]);
        closed.close();
        try {
            IllegalStateException failure =
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    runtime.encodeLocalSessionActorAccepted(
                                            null,
                                            null,
                                            null,
                                            0,
                                            0,
                                            new ZLinkStreamHeader(
                                                    "request", Map.of(), Optional.empty()),
                                            closed));
            assertEquals("Message is closed.", failure.getMessage());
        } finally {
            runtime.closeAsync().toCompletableFuture().join();
        }
    }
}
