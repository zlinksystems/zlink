package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ZLinkSpotAcceptedJournalTest {
    @Test
    void acceptedRouteRecordPreservesRelayIdentityMetadataAndParts() {
        ZLinkBackendReceived received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("journal-node")),
                        Optional.of("source-spot"),
                        Optional.of(17L),
                        MetadataFrame.getDefaultInstance(),
                        ZLinkAcceptedJournalTestRecords.spot(
                                "source-spot",
                                "target-spot",
                                17,
                                "packet",
                                Map.of(),
                                new byte[] {6, 7}),
                        List.of(Message.from("packet"), Message.from(new byte[] {6, 7})),
                        null,
                        () -> {});

        ZLinkSpotAcceptedJournal.Record record =
                ZLinkSpotAcceptedJournal.decode(ZLinkSpotAcceptedJournal.encode(received));

        assertEquals(received.result(), record.result());
        assertEquals(received.routingId(), record.routingId());
        assertEquals(received.spotId(), record.spotId());
        assertEquals(received.requestSeq(), record.requestSequence());
        assertEquals(MetadataFrame.getDefaultInstance(), record.applicationMetadata());
        assertArrayEquals("packet".getBytes(StandardCharsets.UTF_8), record.parts().get(0));
        assertArrayEquals(new byte[] {6, 7}, record.parts().get(1));
        received.close();
    }

    @Test
    void acceptedRemoteMultipartRestoresOriginalParts() {
        try (Message first = Message.from("packet");
                Message second = Message.from(new byte[] {8, 9})) {
            ZLinkSpotAcceptedJournal.Record record =
                    ZLinkSpotAcceptedJournal.decode(
                            ZLinkAcceptedJournalTestRecords.spotMultipart(
                                    "source-spot", "target-spot", 0, List.of(first, second)));

            assertArrayEquals("packet".getBytes(StandardCharsets.UTF_8), record.parts().get(0));
            var decoded = record.parts().get(1);
            assertArrayEquals(new byte[] {8, 9}, decoded);
            decoded[0] = 0;
            assertArrayEquals(new byte[] {8, 9}, record.parts().get(1));
        }
    }
}
