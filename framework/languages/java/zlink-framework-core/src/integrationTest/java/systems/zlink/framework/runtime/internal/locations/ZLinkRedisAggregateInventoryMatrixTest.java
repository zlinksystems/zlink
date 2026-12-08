package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.io.File;
import java.io.IOException;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionException;

@EnabledIfEnvironmentVariable(named = "ZLINK_INVENTORY_MATRIX_MODE", matches = ".+")
final class ZLinkRedisAggregateInventoryMatrixTest {
    @ParameterizedTest(name = "{0}")
    @ValueSource(
            strings = {
                "small-3",
                "two-level-1025",
                "direct-join-1",
                "byte-limited-256",
                "no-membership-change-1",
                "missing-page",
                "missing-participant",
                "damaged-participant",
                "damaged-page",
                "reordered-leaf-entries",
                "reordered-page-index"
            })
    void sharedInventory(String name) throws IOException {
        String mode = System.getenv("ZLINK_INVENTORY_MATRIX_MODE");
        assertTrue(List.of("write", "read").contains(mode));
        String prefix = System.getenv("ZLINK_INVENTORY_MATRIX_PREFIX");
        assertTrue(prefix != null && !prefix.isBlank());
        JsonNode golden =
                new ObjectMapper()
                        .readTree(new File(System.getenv("ZLINK_INVENTORY_MATRIX_GOLDEN")));
        JsonNode rejection = named(golden.get("rejected"), name);
        String base = rejection == null ? name : rejection.get("base").asText();
        boolean direct = base.equals("direct-join-1");
        JsonNode vector = direct ? golden.get("directJoin") : named(golden.get("cases"), base);
        var aggregate = vector.path("aggregate").path("decoded");
        var fence =
                direct
                        ? ZLinkAggregateFence.markerlessRelocation(
                                UUID.fromString(vector.get("relocationId").asText()))
                        : new ZLinkAggregateFence(
                                UUID.fromString(aggregate.get("aggregateId").asText()),
                                Long.parseUnsignedLong(
                                        aggregate.get("aggregateGeneration").asText()));
        byte[] digest = hex(vector.get("root").get("decoded"), "digestSha256");
        var participants = ZLinkLocationGolden.participants(vector);
        try (var provider =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(ZLinkTestRedis.endpoint())
                                .setKeyPrefix(prefix + ":" + name))) {
            var store = new ZLinkAggregateInventoryStore(provider);
            if (mode.equals("write")) {
                assertArrayEquals(
                        digest,
                        store.store(fence, participants, () -> false).toCompletableFuture().join());
                assertRecord(provider, vector.get("root"));
                for (var page : vector.get("pages")) {
                    assertRecord(provider, page);
                }
            } else if (rejection != null) {
                byte[] expected =
                        rejection.has("rootDigestSha256")
                                ? hex(rejection, "rootDigestSha256")
                                : digest;
                var failure =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        store.load(
                                                        fence,
                                                        participants.size(),
                                                        expected,
                                                        () -> false)
                                                .toCompletableFuture()
                                                .join());
                var dataLost =
                        assertInstanceOf(
                                ZLinkAggregateRelocationCoordinator.RelocationDataLostException
                                        .class,
                                failure.getCause());
                assertEquals(expectedRejection(name, rejection), dataLost.getMessage());
            } else {
                var actual =
                        store.load(fence, participants.size(), digest, () -> false)
                                .toCompletableFuture()
                                .join();
                assertEquals(participants.size(), actual.size());
                for (int i = 0; i < actual.size(); i++) {
                    var expected = participants.get(i);
                    var item = actual.get(i);
                    assertEquals(expected.authorityKey(), item.authorityKey());
                    assertEquals(expected.expectedStoreVersion(), item.expectedStoreVersion());
                    assertEquals(expected.ownerTransition(), item.ownerTransition());
                    assertArrayEquals(expected.authorityPayload(), item.authorityPayload());
                    assertArrayEquals(expected.membershipMutation(), item.membershipMutation());
                }
            }
        }
    }

    private static String expectedRejection(String name, JsonNode rejection) {
        return switch (name) {
            case "missing-page", "missing-participant" ->
                    "aggregate inventory value is missing: "
                            + ZLinkLocationGolden.providerKey(
                                            rejection.get("removeKeys").get(0).asText())
                                    .value();
            case "damaged-participant" ->
                    "aggregate participant checksum is invalid: " + replacementKey(rejection);
            case "damaged-page" ->
                    "aggregate inventory page checksum is invalid: " + replacementKey(rejection);
            case "reordered-leaf-entries" ->
                    "aggregate inventory entries are invalid or out of order";
            case "reordered-page-index" -> "aggregate inventory pages are out of order";
            default -> throw new AssertionError("Missing expected error for " + name);
        };
    }

    private static String replacementKey(JsonNode rejection) {
        return ZLinkLocationGolden.providerKey(
                        rejection.get("replaceRecords").get(0).get("key").asText())
                .value();
    }

    private static JsonNode named(JsonNode cases, String name) {
        for (var vector : cases) {
            if (vector.get("name").asText().equals(name)) {
                return vector;
            }
        }
        return null;
    }

    private static void assertRecord(ZLinkRedisLocationStore provider, JsonNode record) {
        var key = ZLinkLocationGolden.providerKey(record.get("key").asText());
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, () -> false).toCompletableFuture().join());
        assertArrayEquals(hex(record, "jcsHex"), found.value().bytes(), key.toString());
    }

    private static byte[] hex(JsonNode node, String field) {
        return HexFormat.of().parseHex(node.get(field).asText());
    }
}
