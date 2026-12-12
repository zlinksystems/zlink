package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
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
            var retire =
                    (ZLinkUserSpotRetireRuntime) ZLinkFrameworkRuntimeTestAccess.spotRetire(host);
            retire.stateMachines
                    .getFirst()
                    .registerReplyRetention(relocationId, location.currentOwnerToken());

            assertTrue(location.isOwnerAdmissionOpen());
            var leaseRenewed = location.renewOwnerLeaseOnce().toCompletableFuture().get();
            firstAttempt.get(5, TimeUnit.SECONDS);
            assertTrue(location.isOwnerAdmissionOpen(), "reply row failure closed owner admission");
            assertTrue(leaseRenewed);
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
        var key = ZLinkRelocationReplyRow.key(relocationId, source,
                "00000000000000000000000000000001");
        byte[] unreadable = {'{'};
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
            var retire =
                    (ZLinkUserSpotRetireRuntime) ZLinkFrameworkRuntimeTestAccess.spotRetire(host);
            store.write(new ZLinkStoreWriteRequest(List.of(),
                            List.of(new ZLinkStorePut(key, unreadable, Duration.ofHours(1)))),
                    () -> false).toCompletableFuture().join();
            var before = assertInstanceOf(ZLinkStoreReadFound.class,
                    store.read(key, () -> false).toCompletableFuture().join()).value();

            retire.stateMachines.getFirst()
                    .registerReplyRetention(relocationId, location.currentOwnerToken());
            retire.renewReplyRows(before.storeNow()).toCompletableFuture().join();

            var after = assertInstanceOf(ZLinkStoreReadFound.class,
                    store.read(key, () -> false).toCompletableFuture().join()).value();
            assertArrayEquals(unreadable, after.bytes());
            assertEquals(before.expiresAt(), after.expiresAt());
            assertEquals(before.version(), after.version());
        }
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
