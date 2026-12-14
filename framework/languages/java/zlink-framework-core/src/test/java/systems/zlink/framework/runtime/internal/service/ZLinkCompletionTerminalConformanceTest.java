package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.file.Files;

final class ZLinkCompletionTerminalConformanceTest {
    @Test
    void consumesIdentityAndWireSeparation() throws Exception {
        JsonNode fixture = fixture();
        assertEquals("zlink.framework.completion-terminal", fixture.path("fixture").asText());
        assertEquals(1, fixture.path("version").asInt());
        assertEquals(128, fixture.path("limits").path("operationIdBits").asInt());
        assertEquals(64, fixture.path("limits").path("replyRouteIdBits").asInt());

        for (JsonNode operation : fixture.path("operations")) {
            long high = Long.parseUnsignedLong(operation.path("operationId").path("high").asText());
            long low = Long.parseUnsignedLong(operation.path("operationId").path("low").asText());
            long replyRoute = Long.parseUnsignedLong(operation.path("replyRouteId").asText());
            assertTrue(high != 0 || low != 0);
            assertNotEquals(0, replyRoute);

            ZLinkServiceM6BWireCodec.InstanceSpotMessage expected =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                            new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                    RoutingId.from("target"),
                                    2,
                                    "spot",
                                    3,
                                    "owner",
                                    4,
                                    5,
                                    "version"),
                            true,
                            6,
                            RoutingId.from("source"),
                            "source-spot",
                            true,
                            high,
                            low,
                            replyRoute);
            var record =
                    ZLinkRouteMeshApplicationWire.instance(
                            expected, MetadataFrame.getDefaultInstance());
            var parsed =
                    ZLinkServiceM6AWireCodec.parseRecord(
                            java.nio.ByteBuffer.wrap(record.toByteArray()));
            ZLinkServiceM6BWireCodec.InstanceSpotMessage decoded =
                    ZLinkRouteMeshApplicationWire.instance(parsed.getInstanceSpot());
            assertEquals(high, decoded.operationHigh());
            assertEquals(low, decoded.operationLow());
            assertEquals(replyRoute, decoded.replyRouteId());
        }
    }

    @Test
    void everySharedRaceRequiresOneApplicationTerminal() throws Exception {
        JsonNode fixture = fixture();
        for (JsonNode scenario : fixture.path("raceScenarios")) {
            assertTrue(
                    scenario.path("applicationCompletionCount").asInt() <= 1,
                    scenario.path("name").asText());
            if (!scenario.path("applicationTerminal").isNull()) {
                assertEquals(
                        1,
                        scenario.path("applicationCompletionCount").asInt(),
                        scenario.path("name").asText());
            }
        }
    }

    private static JsonNode fixture() throws Exception {
        return new ObjectMapper()
                .readTree(
                        Files.readString(
                                ZLinkWireFiles.conformance("completion-terminal-v1.json")));
    }
}
