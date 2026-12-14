package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkRelocationReplyRowRenewalTest {
    @Test
    void replyRowRenewalFailureLeavesOwnerAdmissionOpenAndRetriesNextCycle() throws Exception {
        UUID relocationId = UUID.randomUUID();
        var store = new ZLinkInMemoryLocationStore();
        var attempts = new AtomicInteger();
        var firstAttempt = new CompletableFuture<Void>();
        var retried = new CompletableFuture<Void>();
        var provider =
                (ZLinkLocationStore)
                        Proxy.newProxyInstance(
                                ZLinkLocationStore.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationStore.class},
                                (proxy, method, args) -> {
                                    if (args != null
                                            && args.length != 0
                                            && args[0] instanceof ZLinkStoreScanRequest scan
                                            && scan.prefix().contains(relocationId.toString())) {
                                        if (attempts.incrementAndGet() == 1) {
                                            firstAttempt.complete(null);
                                            return CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "reply row retention scan failed"));
                                        }
                                        retried.complete(null);
                                    }
                                    try {
                                        return method.invoke(store, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options(provider))) {
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
            awaitStartupLeasePublication(location);
            var retire =
                    (ZLinkUserSpotRetireRuntime) ZLinkFrameworkRuntimeTestAccess.spotRetire(host);
            retire.stateMachines
                    .getFirst()
                    .registerReplyRetention(relocationId, location.currentOwnerToken());

            assertTrue(location.isOwnerAdmissionOpen());
            var leaseRenewed = location.renewOwnerLeaseOnce().toCompletableFuture().get();
            assertTrue(leaseRenewed, "owner lease renewal failed");
            firstAttempt.get(5, TimeUnit.SECONDS);
            assertTrue(location.isOwnerAdmissionOpen(), "reply row failure closed owner admission");
            assertEquals(1, attempts.get());

            assertTrue(location.renewOwnerLeaseOnce().toCompletableFuture().get());
            retried.get(5, TimeUnit.SECONDS);
            assertTrue(location.isOwnerAdmissionOpen());
            assertEquals(2, attempts.get());
        }
    }

    @Test
    void writerCycleLeavesUnreadableReplyValueVersionAndExpiryIntact() {
        UUID relocationId = new UUID(1, 2);
        var store = new ZLinkInMemoryProviderLocationStore();
        var source = new ZLinkRelocationReplyRow.Source("source", 1, "61", 1);
        var key =
                ZLinkRelocationReplyRow.key(
                        relocationId, source, "00000000000000000000000000000001");
        byte[] unreadable = {'{'};
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
            var retire =
                    (ZLinkUserSpotRetireRuntime) ZLinkFrameworkRuntimeTestAccess.spotRetire(host);
            store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(
                                                    key, unreadable, Duration.ofHours(1)))),
                            () -> false)
                    .toCompletableFuture()
                    .join();
            var before =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    store.read(key, () -> false).toCompletableFuture().join())
                            .value();

            retire.stateMachines
                    .getFirst()
                    .registerReplyRetention(relocationId, location.currentOwnerToken());
            retire.renewReplyRows(before.storeNow()).toCompletableFuture().join();

            var after =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    store.read(key, () -> false).toCompletableFuture().join())
                            .value();
            assertArrayEquals(unreadable, after.bytes());
            assertEquals(before.expiresAt(), after.expiresAt());
            assertEquals(before.version(), after.version());
        }
    }

    @Test
    void writerRenewsReadablePendingRowButUndecodableReplyIsNotDelivered() throws Exception {
        var relocationId = new UUID(1, 2);
        var source = new ZLinkRelocationReplyRow.Source("source", 1, "61", 1);
        var operation = "00000000000000000000000000000001";
        var key = ZLinkRelocationReplyRow.key(relocationId, source, operation);
        var store = new ZLinkInMemoryProviderLocationStore();
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
            var retire =
                    (ZLinkUserSpotRetireRuntime) ZLinkFrameworkRuntimeTestAccess.spotRetire(host);
            var writer = location.currentOwnerToken();
            // The reply field contains valid base64 for one byte, which cannot hold a frame count.
            byte[] row =
                    ("""
                    {"formatVersion":"1","objectKey":"zla1:s:4:room","operationId":"%s","relocationId":"%s",
                    "reply":"AA==","replyRouteId":"1",
                    "source":{"leaseGeneration":"1","nodeGeneration":"1","nodeRid":"61","ownerId":"source"},
                    "state":"pending","writer":{"leaseGeneration":"%s","ownerId":"%s"}}
                    """)
                            .replace("\n", "")
                            .formatted(
                                    operation,
                                    relocationId,
                                    Long.toUnsignedString(writer.leaseGeneration()),
                                    writer.ownerId())
                            .getBytes(StandardCharsets.UTF_8);
            store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(new ZLinkStorePut(key, row, Duration.ofHours(1)))),
                            () -> false)
                    .toCompletableFuture()
                    .join();
            var before =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    store.read(key, () -> false).toCompletableFuture().join())
                            .value();

            retire.stateMachines.getFirst().registerReplyRetention(relocationId, writer);
            retire.renewReplyRows(before.storeNow()).toCompletableFuture().join();

            var renewed =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    store.read(key, () -> false).toCompletableFuture().join())
                            .value();
            assertArrayEquals(row, renewed.bytes());
            assertNotEquals(before.version(), renewed.version());
            assertTrue(renewed.expiresAt().isAfter(before.expiresAt()));
            var pending = ZLinkRelocationReplyRow.decode(key, renewed.bytes());
            assertEquals(ZLinkRelocationReplyRow.State.PENDING, pending.state());

            var relays = new AtomicInteger();
            var peer =
                    ZLinkUserSpotRetireTargetFixture.recoveryNode(
                            new ZLinkServiceM6BWireCodec(),
                            List.of(),
                            relays,
                            new java.util.ArrayList<>(),
                            new java.util.ArrayList<>(),
                            new java.util.ArrayList<>());
            ZLinkLocationRepository repository =
                    new ZLinkUserSpotRetireTargetFixture.AuthorityState().proxy();
            var endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            RoutingId.from("target"),
                            1,
                            new ZLinkAggregateRelocationCoordinator(repository),
                            new ZLinkUserSpotAggregateStagingOwner(
                                    new ZLinkUserSpotRetireTargetFixture.FakeStagingBackend()),
                            ignored -> ZLinkUserSpotRetireTargetFixture.TestSpot.class,
                            null,
                            null,
                            Duration.ofSeconds(1),
                            ignored -> CompletableFuture.completedFuture(null),
                            null,
                            ZLinkSpotRetireControl.client(peer),
                            repository,
                            null);
            var send =
                    ZLinkUserSpotRetireTargetEndpoint.class.getDeclaredMethod(
                            "sendStored", ZLinkRelocationReplyRow.class);
            send.setAccessible(true);
            var failure =
                    assertThrows(
                            InvocationTargetException.class, () -> send.invoke(endpoint, pending));
            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, relays.get());
            var retained =
                    assertInstanceOf(
                                    ZLinkStoreReadFound.class,
                                    store.read(key, () -> false).toCompletableFuture().join())
                            .value();
            assertEquals(renewed.version(), retained.version());
            assertArrayEquals(row, retained.bytes());
        }
    }

    private static void awaitStartupLeasePublication(ZLinkLocationRuntime runtime)
            throws Exception {
        // The host can signal Serving before the Location runtime settles its startup publication.
        // Wait outside the state lane so the tested renewal owns a fresh publication.
        var stateLane = ZLinkLocationRuntime.class.getDeclaredField("stateLane");
        stateLane.setAccessible(true);
        var recovery = ZLinkLocationRuntime.class.getDeclaredField("ownerLeaseRecoveryOperation");
        recovery.setAccessible(true);
        var publication =
                ((ZLinkStateLane) stateLane.get(runtime))
                        .runAsync(
                                () -> {
                                    try {
                                        var operation = recovery.get(runtime);
                                        if (operation == null)
                                            return CompletableFuture.completedFuture(null);
                                        var completion =
                                                operation
                                                        .getClass()
                                                        .getDeclaredMethod("completion");
                                        completion.setAccessible(true);
                                        return (CompletionStage<?>) completion.invoke(operation);
                                    } catch (ReflectiveOperationException failure) {
                                        throw new AssertionError(failure);
                                    }
                                })
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        publication.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions options(ZLinkLocationStore provider) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(provider);
        options.addRelocationStore(new InMemoryRelocationStore());
        options.configureLocations().setOwnerLeaseTtl(Duration.ofMinutes(2));
        options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofMinutes(1));
        var mesh = options.addRouteMesh("reply-retention").listen("inproc://reply-retention");
        mesh.channelName("reply-retention").server();
        mesh.objects()
                .server()
                .addSpotFactory(
                        "room",
                        ZLinkUserSpotRetireSourceFixture.LiveSpot.class,
                        factory ->
                                factory.preserveStateWith(
                                        ZLinkUserSpotRetireSourceFixture.SnapshotAdapter.class));
        options.validate();

        return options;
    }
}
