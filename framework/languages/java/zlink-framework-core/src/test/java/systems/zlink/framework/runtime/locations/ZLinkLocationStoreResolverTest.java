package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

class ZLinkLocationStoreResolverTest {
    @Test
    void disabledRegistrationResolvesToNull() {
        assertNull(
                ZLinkLocationStoreResolver.resolve(
                        new ZLinkLocationRegistration(), ZLinkHandlerActivator.reflection()));
    }

    @Test
    void explicitUnifiedStoreInstanceIsReusedForAllRoles() {
        ZLinkInMemoryLocationStore store = new ZLinkInMemoryLocationStore();
        ZLinkLocationRegistration registration = new ZLinkLocationRegistration();
        registration.setStoreInstance(store);

        ZLinkRegisteredLocationStores stores =
                ZLinkLocationStoreResolver.resolve(
                        registration, ZLinkHandlerActivator.reflection());

        assertSame(stores.peerStore(), stores.spotStore());
        assertSame(stores.peerStore(), stores.actorStore());
        assertSame(stores.peerStore(), stores.routeStore());
        assertSame(stores.peerStore(), stores.ownerLeaseStore());
        assertSame(stores.peerStore(), stores.unifiedStore());
        assertSame(store, ((ZLinkProviderLocationRepository) stores.unifiedStore()).provider());
    }

    @Test
    void ownerLeaseRefreshTimePreservesRegressedStoreClock() {
        DescendingLeaseClockStore store =
                new DescendingLeaseClockStore(
                        Instant.parse("2026-07-13T14:04:23.422Z"),
                        Instant.parse("2026-07-13T14:04:23.231Z"));
        try (ZLinkLocationRuntime runtime =
                new ZLinkLocationRuntime(
                        store, "owner-a", Duration.ofMinutes(1), Duration.ofDays(1))) {
            runtime.start(RoutingId.from("node-a")).toCompletableFuture().join();
            assertEquals(Instant.parse("2026-07-13T14:04:23.422Z"), runtime.ownerLeaseRenewedAt());

            runtime.renewOwnerLeaseOnce().toCompletableFuture().join();

            assertEquals(Instant.parse("2026-07-13T14:04:23.231Z"), runtime.ownerLeaseRenewedAt());
        }
    }

    private static final class DescendingLeaseClockStore extends ZLinkLocationStoreTestAdapter {
        private final ArrayDeque<Instant> storeTimes;

        private DescendingLeaseClockStore(Instant... storeTimes) {
            this.storeTimes = new ArrayDeque<>(List.of(storeTimes));
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String ownerId, Duration leaseTtl) {
            Instant storeNow = storeTimes.removeFirst();
            return CompletableFuture.completedFuture(
                    new ZLinkOwnerLeaseClaimed(
                            new ZLinkLocationOwnerToken(ownerId, 1L),
                            storeNow.plus(leaseTtl),
                            storeNow));
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token, Duration leaseTtl) {
            Instant storeNow = storeTimes.removeFirst();
            return CompletableFuture.completedFuture(
                    new ZLinkOwnerLeaseRenewed(storeNow.plus(leaseTtl), storeNow));
        }
    }
}
