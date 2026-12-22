package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.ByteBuffer;

final class ZLinkInstanceReadyWireContractTest {
    @Test
    void readyInstanceCallProducesCanonicalRouteWithInstanceIntent() throws Exception {
        assertCanonicalIntent(true);
    }

    @Test
    void readyOrdinaryCallProducesCanonicalRouteWithoutInstanceIntent() throws Exception {
        assertCanonicalIntent(false);
    }

    private static void assertCanonicalIntent(boolean instanceIntent) {
        var message =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                RoutingId.from("owner"),
                                1,
                                "instance",
                                2,
                                "owner",
                                3,
                                4,
                                "version"),
                        instanceIntent,
                        5,
                        RoutingId.from("source"),
                        null,
                        true,
                        6,
                        7,
                        8L);
        byte[] head =
                ZLinkRouteMeshApplicationWire.instance(message, MetadataFrame.getDefaultInstance())
                        .toByteArray();
        var record = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(head));
        ZLinkServiceM6AWireCodec.validatePayload(record, 0, ServiceWireValidator.NO_CONTEXT);
        var route = record.getInstanceSpot().getRoute();
        assertTrue(route.hasCase1());
        assertEquals(instanceIntent, route.getCase1().getInstanceIntent());
        assertEquals(message, ZLinkRouteMeshApplicationWire.instance(record.getInstanceSpot()));
    }
}
