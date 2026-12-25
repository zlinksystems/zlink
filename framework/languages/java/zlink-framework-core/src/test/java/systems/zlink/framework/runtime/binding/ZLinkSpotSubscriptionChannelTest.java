package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

final class ZLinkSpotSubscriptionChannelTest {
    @Test
    void runtimeTopicIsDeliveredOnlyOnItsRegisteredChannel() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.addChannel("events");
            node.addChannel("other");
            node.setRoutingId(RoutingId.from("subscription-node"));
            node.setBind("inproc://subscription-" + java.util.UUID.randomUUID());
            node.start();
            var spots = (ZLinkJavaRawSpotNode) node.spotNode();
            var target = (ZLinkJavaRawSpot) spots.createSpot("target");
            String topic = "orders." + target.lifecycleGeneration();
            var invalidChannel =
                    assertThrows(
                            systems.zlink.framework.errors.ZLinkConfigurationException.class,
                            () -> target.setSubscription("missing", topic));
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    invalidChannel.kind());
            target.setSubscription("events", topic);
            try (var part = Message.from("payload")) {
                spots.enqueueLogicalMulticast(
                        "other",
                        topic,
                        RoutingId.from("source"),
                        MetadataFrame.getDefaultInstance(),
                        null,
                        List.of(part));
                var wrongChannel = target.subscribe(ZLinkBackendRecvMode.DONT_WAIT);
                if (wrongChannel != null) wrongChannel.parts().forEach(Message::close);
                assertNull(wrongChannel);
                spots.enqueueLogicalMulticast(
                        "events",
                        topic,
                        RoutingId.from("source"),
                        MetadataFrame.getDefaultInstance(),
                        null,
                        List.of(part));
                var received = target.subscribe(ZLinkBackendRecvMode.DONT_WAIT);
                assertNotNull(received);
                try {
                    assertEquals("events", received.channelName());
                    assertEquals(topic, received.topic());
                } finally {
                    received.parts().forEach(Message::close);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publishTheRelocationTakesLeavesNoWorkOrPayloadOnTheNode(boolean recordFails) {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("relocation-target"));
            var spots = (ZLinkJavaRawSpotNode) node.spotNode();
            var spot = (ZLinkJavaRawSpot) spots.createSpot("room");
            var offered = new ArrayList<String>();
            var type = ZLinkInternalSpotNode.RelocationStagingIngressHandler.class;
            spots.setRelocationStagingIngressHandler(
                    type.cast(
                            Proxy.newProxyInstance(
                                    type.getClassLoader(),
                                    new Class<?>[] {type},
                                    (proxy, method, arguments) -> {
                                        if (!method.getName().equals("handlePublish")) return null;
                                        offered.add(arguments[1] + " to " + arguments[0]);
                                        if (recordFails) throw new IllegalStateException("record");
                                        return true;
                                    })));
            try (var part = Message.from("payload")) {
                var message =
                        new ZLinkBackendTopicMessage(
                                Optional.of(RoutingId.from("publisher")),
                                "events",
                                "orders",
                                MetadataFrame.getDefaultInstance(),
                                List.of(part));
                if (recordFails) {
                    assertThrows(
                            IllegalStateException.class,
                            () -> spot.holdPublishForRelocation(message));
                } else {
                    assertTrue(spot.holdPublishForRelocation(message));
                }
                assertEquals(List.of("publisher to room"), offered);
                assertTrue(part.isEmpty(), "the node must close its copy");
                assertNull(spot.subscribe(ZLinkBackendRecvMode.DONT_WAIT));
            }
        }
    }
}
