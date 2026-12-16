package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.regex.Pattern;

final class ZLinkAuthorityReadAggregateStorageGoldenTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final JsonNode GOLDEN = ZLinkLocationGolden.readAggregateStorage();

    @Test
    void readsAuthorityCasesFromCommonAggregateStorageGolden() {
        JsonNode cases = GOLDEN.path("authorityReadCases");
        assertTrue(cases.isArray() && !cases.isEmpty(), "authorityReadCases must not be empty");

        for (JsonNode vector : cases) {
            var participantRow = vector.path("participantRow");
            String[] originalKeySegments =
                    participantRow.path("originalKey").asText().split(Pattern.quote("\0"), -1);
            ZLinkStoreKey participantKey =
                    ZLinkOpaqueRecordKey.of(
                            originalKeySegments[0],
                            Arrays.copyOfRange(originalKeySegments, 1, originalKeySegments.length));
            JsonNode aggregateRow = vector.path("aggregateRow");
            JsonNode payloadRow = vector.path("participantPayloadRow");
            var aggregate =
                    new ZLinkStorePut(
                            ZLinkLocationGolden.providerKey(aggregateRow.path("key").asText()),
                            HEX.parseHex(aggregateRow.path("jcsHex").asText()),
                            null);
            var payload =
                    new ZLinkStorePut(
                            ZLinkLocationGolden.providerKey(payloadRow.path("key").asText()),
                            HEX.parseHex(payloadRow.path("hex").asText()),
                            null);
            var isolated = new ZLinkInMemoryProviderLocationStore();
            seed(
                    isolated,
                    new ZLinkStorePut(
                            participantKey,
                            participantRow
                                    .path("record")
                                    .toString()
                                    .getBytes(StandardCharsets.UTF_8),
                            null),
                    aggregate,
                    payload);
            var isolatedRepository = new ZLinkProviderLocationRepository(isolated);
            String authorityKey = vector.path("authorityKey").asText();
            assertUnreadable(isolatedRepository, authorityKey);
            var marker =
                    ZLinkOpaqueRecordKey.of(
                            "authority-isolation", originalKeySegments[1], originalKeySegments[2]);
            var isolationVersion = version(isolated, marker);

            // The legacy storage vector uses a placeholder source payload. Use a readable source
            // while keeping the aggregate, target payload, and all expected projection values.
            var source = (ObjectNode) participantRow.required("record").deepCopy();
            var allocation = source.required("allocation");
            var descriptor = allocation.required("descriptor");
            byte[] sourcePayload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    allocation.required("stableType").asText(),
                                    originalKeySegments[2],
                                    "source-entry",
                                    1,
                                    1,
                                    source.required("ownerId").asText(),
                                    source.required("ownerLeaseGeneration").asLong(),
                                    descriptor.required("meshName").asText(),
                                    RoutingId.fromHex(descriptor.required("routingIdHex").asText()),
                                    allocation.required("descriptorLifecycleGeneration").asLong());
            source.put("payload", Base64.getEncoder().encodeToString(sourcePayload));
            var readable =
                    new ZLinkStorePut(
                            participantKey,
                            source.toString().getBytes(StandardCharsets.UTF_8),
                            null);
            // A raw replacement cannot bypass the marker from the unreadable vector.
            seed(isolated, readable);
            assertUnreadable(isolatedRepository, authorityKey);
            assertEquals(isolationVersion, version(isolated, marker));

            // Project the same aggregate independently of that active isolation.
            var provider = new ZLinkInMemoryProviderLocationStore();
            seed(provider, readable, aggregate, payload);
            var repository = new ZLinkProviderLocationRepository(provider);
            String physicalStoreVersion = version(provider, participantKey);

            var result =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(authorityKey, () -> false)
                                    .toCompletableFuture()
                                    .join());
            JsonNode expected = vector.path("expected");
            assertEquals(expected.path("ownerId").asText(), result.ownerId());
            assertEquals(
                    Long.parseUnsignedLong(expected.path("ownerLeaseGeneration").asText()),
                    result.ownerLeaseGeneration());
            assertEquals(
                    Long.parseUnsignedLong(expected.path("authorityOwnerGeneration").asText()),
                    result.authorityOwnerGeneration());
            assertEquals(
                    expected.path("descriptor").path("meshName").asText(),
                    result.allocation().descriptor().meshName());
            assertEquals(
                    expected.path("descriptor").path("routingIdHex").asText(),
                    result.allocation().descriptor().rid().toHex());
            assertEquals(
                    Long.parseUnsignedLong(expected.path("descriptorLifecycleGeneration").asText()),
                    result.allocation().descriptorLifecycleGeneration());
            assertEquals(
                    Long.parseUnsignedLong(expected.path("objectGeneration").asText()),
                    result.objectGeneration());
            assertArrayEquals(HEX.parseHex(expected.path("payload").asText()), result.payload());
            assertEquals(physicalStoreVersion, result.storeVersion());
        }
    }

    private static void seed(ZLinkInMemoryProviderLocationStore provider, ZLinkStorePut... rows) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                provider.write(new ZLinkStoreWriteRequest(List.of(), List.of(rows)), () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static String version(ZLinkInMemoryProviderLocationStore provider, ZLinkStoreKey key) {
        return assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(key, () -> false).toCompletableFuture().join())
                .value()
                .version()
                .value();
    }

    private static void assertUnreadable(ZLinkProviderLocationRepository repository, String key) {
        var unreadable =
                assertThrows(
                        CompletionException.class,
                        () -> repository.read(key, () -> false).toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, unreadable.getCause()).kind());
    }
}
