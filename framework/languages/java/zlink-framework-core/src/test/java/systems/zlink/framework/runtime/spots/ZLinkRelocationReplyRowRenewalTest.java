package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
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

        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(host);
            // start() returns at startupReady, before the startup owner publication finishes.
            // A renewal that joins it runs no reply-row scan, so wait for it first; a call after
            // it finished republishes without a scan (admission was not open).
            location.publishWithStartupOwnerLease().toCompletableFuture().join();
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
}
