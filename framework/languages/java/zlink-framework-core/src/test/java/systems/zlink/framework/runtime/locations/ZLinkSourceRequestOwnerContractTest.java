package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.StoreNews;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Cross-language source request owner contract (fixture
 * framework/runtime/protocol/fixtures/source-request-owner.json): the first accepting owner reads
 * OwnerId and LeaseGeneration from the admitted peer's descriptor, from the polled descriptors
 * first and the Store once otherwise, and ends the request Unavailable without a live descriptor.
 */
final class ZLinkSourceRequestOwnerContractTest {
    private static final Duration POLLING_INTERVAL = Duration.ofSeconds(10);
    private static final Duration LEASE_TTL = Duration.ofSeconds(1);
    private static final Instant STORE_NOW = Instant.parse("2026-10-19T00:00:00Z");
    private static final ZLinkStoreId STORE_ID = new ZLinkStoreId(1L, 1L);

    @TestFactory
    List<DynamicTest> sourceRequestOwnerCases() throws Exception {
        JsonNode fixture =
                new ObjectMapper()
                        .readTree(
                                ZLinkWireFiles.protocolFixture("source-request-owner.json")
                                        .toFile());
        List<DynamicTest> tests = new ArrayList<>();
        for (JsonNode scenario : fixture.get("cases")) {
            tests.add(
                    DynamicTest.dynamicTest(
                            "SourceRequestOwner_" + scenario.get("name").asText(),
                            () -> assertCase(fixture, scenario)));
        }
        return tests;
    }

    private static void assertCase(JsonNode fixture, JsonNode scenario) throws Exception {
        String meshName = fixture.get("meshName").asText();
        RoutingId rid = RoutingId.from(fixture.get("peer").get("nodeRid").asText());
        long nodeGeneration = fixture.get("peer").get("nodeGeneration").asLong();
        String ownerId = fixture.get("descriptor").get("ownerId").asText();
        long leaseGeneration = fixture.get("descriptor").get("leaseGeneration").asLong();
        boolean stored = scenario.get("stored").asBoolean();
        boolean polled = scenario.get("polled").asBoolean();
        boolean leaseLive = scenario.get("leaseLive").asBoolean();

        var confirmedStoreTime = new AtomicReference<>(STORE_NOW);
        var storeNow = new AtomicReference<>(STORE_NOW);
        var descriptorReads = new AtomicInteger();
        ZLinkMeshNodeDescriptor descriptor =
                descriptor(meshName, rid, nodeGeneration, ownerId, leaseGeneration);
        ZLinkLocationRepository store =
                repository(
                        stored ? List.of(descriptor) : List.of(),
                        new ZLinkLocationOwnerToken(ownerId, leaseGeneration),
                        storeNow,
                        descriptorReads);
        var resolver =
                new ZLinkMeshPeerAuthorityResolver(
                        store, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt));
        if (polled) {
            assertTrue(resolve(resolver, meshName, rid, nodeGeneration).isPresent());
            descriptorReads.set(0);
        }
        if (!leaseLive) {
            Instant expired = STORE_NOW.plus(LEASE_TTL.multipliedBy(2));
            confirmedStoreTime.set(expired);
            storeNow.set(expired);
        }

        Optional<ZLinkInternalMeshNode.PeerAuthorityFence> recorded =
                resolve(resolver, meshName, rid, nodeGeneration);

        assertEquals(scenario.get("storeDescriptorReads").asInt(), descriptorReads.get());
        if ("accepted".equals(scenario.get("result").asText())) {
            assertEquals(
                    Optional.of(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    rid, nodeGeneration, ownerId, leaseGeneration)),
                    recorded);
        } else {
            assertEquals(Optional.empty(), recorded);
        }
    }

    @TestFactory
    List<DynamicTest> rememberedOwnerValues() throws Exception {
        JsonNode root =
                new ObjectMapper()
                        .readTree(
                                ZLinkWireFiles.protocolFixture("source-request-owner.json")
                                        .toFile());
        List<DynamicTest> tests = new ArrayList<>();
        for (JsonNode scenario : root.get("rememberedOwnerCases")) {
            tests.add(
                    DynamicTest.dynamicTest(
                            scenario.get("name").asText(),
                            () -> runRememberedOwnerCase(root, scenario)));
        }
        return tests;
    }

    private static void runRememberedOwnerCase(JsonNode root, JsonNode scenario) throws Exception {
        String meshName = root.get("meshName").asText();
        RoutingId rid = RoutingId.from(root.get("peer").get("nodeRid").asText());
        long nodeGeneration = root.get("peer").get("nodeGeneration").asLong();
        String ownerId = root.get("descriptor").get("ownerId").asText();
        long leaseGeneration = root.get("descriptor").get("leaseGeneration").asLong();

        var localNanos = new AtomicLong();
        var right =
                new ZLinkExecutionRight(
                        ZLinkElapsedTime.of(localNanos::get),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(3),
                        Duration.ofSeconds(60),
                        true,
                        () -> {});
        right.storeIdentified(STORE_ID);
        right.storeAnswered(new StoreNews(STORE_ID, STORE_NOW));
        var storeNow = new AtomicReference<>(STORE_NOW);
        var descriptorReads = new AtomicInteger();
        var failStore = new AtomicBoolean();
        var leaseLive = new AtomicBoolean(true);
        ZLinkMeshNodeDescriptor descriptor =
                descriptor(meshName, rid, nodeGeneration, ownerId, leaseGeneration);
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "listMeshNodes" -> {
                                                descriptorReads.incrementAndGet();
                                                yield failStore.get()
                                                        ? CompletableFuture.failedFuture(
                                                                new RuntimeException("store down"))
                                                        : CompletableFuture.completedFuture(
                                                                new ZLinkLocationPage<>(
                                                                        List.of(descriptor), null));
                                            }
                                            case "readOwnerLease" -> {
                                                if (failStore.get()) {
                                                    yield CompletableFuture.failedFuture(
                                                            new RuntimeException("store down"));
                                                }
                                                yield CompletableFuture.completedFuture(
                                                        leaseLive.get()
                                                                ? new ZLinkOwnerLeaseFound(
                                                                        new ZLinkLocationOwnerToken(
                                                                                ownerId,
                                                                                leaseGeneration),
                                                                        STORE_NOW.plus(LEASE_TTL),
                                                                        storeNow.get())
                                                                : new ZLinkOwnerLeaseMissing());
                                            }
                                            case "toString" -> "remembered-owner-store";
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var resolver = new ZLinkMeshPeerAuthorityResolver(store, right::hasStoreTimeReached);
        var expected =
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        rid, nodeGeneration, ownerId, leaseGeneration);
        assertEquals(Optional.of(expected), resolve(resolver, meshName, rid, nodeGeneration));
        descriptorReads.set(0);

        if (scenario.get("localClockAdvanced").asBoolean()) {
            // Local time alone never confirms a Store time (§5.1).
            localNanos.addAndGet(LEASE_TTL.multipliedBy(2).toNanos());
        }
        if (scenario.get("storeTimeReachedExpiry").asBoolean()) {
            Instant expired = STORE_NOW.plus(LEASE_TTL);
            right.storeAnswered(new StoreNews(STORE_ID, expired));
            storeNow.set(expired);
        }
        if (scenario.get("descriptorTokenChanged").asBoolean()) {
            var next = descriptor(meshName, rid, nodeGeneration, ownerId, leaseGeneration + 1);
            failStore.set(true);
            resolver.observeDescriptors(
                    meshName,
                    ZLinkOwnerLeaseReadOrder.begin(resolver.storeEpoch()),
                    List.of(next),
                    (id, gen) -> false);
        }
        if (scenario.get("storeCommunicationFailure").asBoolean()) {
            failStore.set(true);
        }
        if (scenario.get("leaseMissing").asBoolean()) {
            leaseLive.set(false);
            long epoch = resolver.storeEpoch();
            resolver.observeDescriptors(
                    meshName,
                    ZLinkOwnerLeaseReadOrder.begin(epoch),
                    List.of(descriptor),
                    (id, gen) -> false);
            resolver.observeOwnerLease(
                    meshName,
                    ownerId,
                    List.of(descriptor),
                    new ZLinkLiveLocationRows.LeaseReadOutcome(
                            ZLinkOwnerLeaseReadOrder.begin(epoch),
                            new ZLinkOwnerLeaseMissing(),
                            null));
        }

        if (scenario.get("retained").asBoolean()) {
            assertEquals(Optional.of(expected), resolve(resolver, meshName, rid, nodeGeneration));
            assertEquals(0, descriptorReads.get());
        } else if (scenario.get("descriptorTokenChanged").asBoolean()) {
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () ->
                            resolver.resolve(meshName, rid, nodeGeneration)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
        } else {
            assertEquals(Optional.empty(), resolve(resolver, meshName, rid, nodeGeneration));
        }
    }

    private static Optional<ZLinkInternalMeshNode.PeerAuthorityFence> resolve(
            ZLinkMeshPeerAuthorityResolver resolver,
            String meshName,
            RoutingId rid,
            long nodeGeneration)
            throws Exception {
        return resolver.resolve(meshName, rid, nodeGeneration)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
    }

    private static ZLinkLocationRepository repository(
            List<ZLinkMeshNodeDescriptor> descriptors,
            ZLinkLocationOwnerToken lease,
            AtomicReference<Instant> storeNow,
            AtomicInteger descriptorReads) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "listMeshNodes" -> {
                                        descriptorReads.incrementAndGet();
                                        yield CompletableFuture.completedFuture(
                                                new ZLinkLocationPage<>(descriptors, null));
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    lease.ownerId().equals(args[0])
                                                            ? new ZLinkOwnerLeaseFound(
                                                                    lease,
                                                                    STORE_NOW.plus(LEASE_TTL),
                                                                    storeNow.get())
                                                            : new ZLinkOwnerLeaseMissing());
                                    case "toString" -> "source-request-owner-store";
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            String meshName,
            RoutingId rid,
            long nodeGeneration,
            String ownerId,
            long leaseGeneration) {
        return new ZLinkMeshNodeDescriptor(
                meshName,
                rid,
                nodeGeneration,
                1,
                "tcp://127.0.0.1:7000",
                Map.of(),
                1,
                List.of(),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.empty(),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 0),
                        new ZLinkCapacityUsage(0, 0, 0),
                        List.of()),
                new ZLinkActivationConcurrency(0, 1),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "security",
                ownerId,
                leaseGeneration,
                STORE_NOW);
    }
}
