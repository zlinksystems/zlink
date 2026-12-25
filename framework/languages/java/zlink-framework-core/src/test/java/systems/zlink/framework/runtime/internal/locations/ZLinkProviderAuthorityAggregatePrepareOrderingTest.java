package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValue;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkProviderAuthorityAggregatePrepareOrderingTest {
    @Test
    void aggregatePrepareSealsInventoryBeforeClaimAcrossCrashWindows() {
        for (var point :
                List.of(
                        AggregatePrepareFaultStore.Point.AFTER_FIRST_PAGE,
                        AggregatePrepareFaultStore.Point.BEFORE_CLAIM,
                        AggregatePrepareFaultStore.Point.AFTER_CLAIM)) {
            var fixture =
                    ZLinkProviderAuthorityRepositoryTest.preparedFixture(
                            1, new UUID(0, 5354 + point.ordinal()), 1);
            var crashing = new AggregatePrepareFaultStore(fixture.store(), point);
            assertThrows(
                    java.util.concurrent.CompletionException.class,
                    () ->
                            new ZLinkProviderAuthorityRepository(crashing)
                                    .prepareAggregate(fixture.request(), () -> false)
                                    .toCompletableFuture()
                                    .join());

            var key = ZLinkProviderAuthorityRepositoryTest.aggregateKey(fixture.request());
            var aggregate = fixture.store().read(key, () -> false).toCompletableFuture().join();
            var root =
                    fixture.store()
                            .read(
                                    new ZLinkStoreKey(
                                            "zlink:v11:aggregate-inventory:"
                                                    + fixture.request().aggregateId()
                                                    + ":1:root"),
                                    () -> false)
                            .toCompletableFuture()
                            .join();
            if (point == AggregatePrepareFaultStore.Point.AFTER_CLAIM) {
                assertInstanceOf(ZLinkStoreReadFound.class, aggregate);
                assertInstanceOf(ZLinkStoreReadFound.class, root);
            } else {
                assertInstanceOf(ZLinkStoreReadMissing.class, aggregate);
                if (point == AggregatePrepareFaultStore.Point.AFTER_FIRST_PAGE) {
                    assertInstanceOf(ZLinkStoreReadMissing.class, root);
                }
            }

            assertInstanceOf(
                    ZLinkAggregatePrepared.class,
                    new ZLinkProviderAuthorityRepository(fixture.store())
                            .prepareAggregate(fixture.request(), () -> false)
                            .toCompletableFuture()
                            .join());
        }
    }

    @Test
    void concurrentAggregatePrepareWithDifferentInventoryKeepsClaimWinnerList() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(1, new UUID(0, 5360), 1);
        var request = fixture.request();
        var original = request.participants().getFirst();
        var competingParticipant =
                new ZLinkAggregateParticipant(
                        original.authorityKey(),
                        original.objectGeneration(),
                        original.sourceAuthorityOwnerGeneration(),
                        original.expectedStoreVersion(),
                        original.ownerTransition(),
                        original.authorityPayload(),
                        new byte[] {99});
        var competing =
                new ZLinkAggregatePrepareRequest(
                        request.aggregateId(),
                        request.aggregateGeneration(),
                        List.of(competingParticipant),
                        request.targetDescriptor(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.capacityBundle(),
                        request.targetOwner());
        var barrier = new AggregatePrepareBarrierStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(barrier);
        var first = repository.prepareAggregate(request, () -> false).toCompletableFuture();
        var second = repository.prepareAggregate(competing, () -> false).toCompletableFuture();
        var firstResult = first.join();
        var secondResult = second.join();

        assertEquals(
                1,
                java.util.stream.Stream.of(firstResult, secondResult)
                        .filter(result -> result instanceof ZLinkAggregatePrepared)
                        .count());
        assertEquals(
                1,
                java.util.stream.Stream.of(firstResult, secondResult)
                        .filter(result -> result instanceof ZLinkAggregateConflict)
                        .count());
        var winner = firstResult instanceof ZLinkAggregatePrepared ? request : competing;
        var winnerRetry =
                new ZLinkProviderAuthorityRepository(fixture.store())
                        .prepareAggregate(winner, () -> false)
                        .toCompletableFuture()
                        .join();
        assertTrue(
                winnerRetry instanceof ZLinkAggregatePrepared
                        || winnerRetry instanceof ZLinkAggregateAlreadyPrepared);
    }

    @Test
    void inventoryMismatchAfterClaimKeepsDataLostFailure() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(1, new UUID(0, 5361), 1);
        var store =
                new AggregatePrepareFaultStore(
                        fixture.store(),
                        AggregatePrepareFaultStore.Point.AFTER_CLAIM_INVENTORY_MISMATCH);

        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                new ZLinkProviderAuthorityRepository(store)
                                        .prepareAggregate(fixture.request(), () -> false)
                                        .toCompletableFuture()
                                        .join());

        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class,
                failure.getCause());
    }

    /** Location runtime §6.1: the batch that creates the aggregate holds the writer's lease. */
    @Test
    void aLeaseThatEndsAfterTheInventoryCreatesNoAggregate() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(1, new UUID(0, 5362), 1);
        var store =
                new AggregatePrepareFaultStore(
                        fixture.store(), AggregatePrepareFaultStore.Point.LEASE_ENDS_BEFORE_CLAIM);
        var writer = new ZLinkProviderLocationRepository(store);
        var token =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                writer.claimOwnerLease("writer", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        store.endLease =
                () ->
                        new ZLinkProviderLocationRepository(fixture.store())
                                .releaseOwnerLease(token)
                                .toCompletableFuture()
                                .join();

        assertInstanceOf(
                ZLinkAggregateConflict.class,
                writer.prepareAggregate(fixture.request(), () -> false)
                        .toCompletableFuture()
                        .join());
        assertTrue(store.failed, "The lease ended after the inventory was written");
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.store()
                        .read(
                                ZLinkProviderAuthorityRepositoryTest.aggregateKey(
                                        fixture.request()),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static final class AggregatePrepareFaultStore implements ZLinkLocationStore {
        enum Point {
            AFTER_FIRST_PAGE,
            BEFORE_CLAIM,
            LEASE_ENDS_BEFORE_CLAIM,
            AFTER_CLAIM,
            AFTER_CLAIM_INVENTORY_MISMATCH
        }

        private final ZLinkLocationStore delegate;
        private final Point point;
        private boolean failed;
        private boolean claimWritten;
        private Runnable endLease;

        AggregatePrepareFaultStore(ZLinkLocationStore delegate, Point point) {
            this.delegate = delegate;
            this.point = point;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation)
                    .thenApply(
                            result -> {
                                if (claimWritten
                                        && point == Point.AFTER_CLAIM_INVENTORY_MISMATCH
                                        && key.value().endsWith(":root")
                                        && result instanceof ZLinkStoreReadFound found) {
                                    var value = found.value();
                                    return new ZLinkStoreReadFound(
                                            new ZLinkStoreValue(
                                                    new byte[] {0},
                                                    value.version(),
                                                    value.expiresAt(),
                                                    value.storeNow()));
                                }
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean page =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().value().contains(":page:"));
            boolean claim =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key()
                                                            .value()
                                                            .startsWith("zlink:v11:aggregate:")
                                                    && !put.key()
                                                            .value()
                                                            .contains("aggregate-inventory"));
            if (!failed && claim && point == Point.BEFORE_CLAIM) {
                failed = true;
                return CompletableFuture.failedFuture(
                        new IllegalStateException("simulated stop before claim"));
            }
            if (!failed && claim && point == Point.LEASE_ENDS_BEFORE_CLAIM) {
                failed = true;
                endLease.run();
            }
            return delegate.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                if (!failed
                                        && (page && point == Point.AFTER_FIRST_PAGE
                                                || claim && point == Point.AFTER_CLAIM)) {
                                    failed = true;
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("simulated process stop"));
                                }
                                if (claim && point == Point.AFTER_CLAIM_INVENTORY_MISMATCH) {
                                    claimWritten = true;
                                }
                                return CompletableFuture.completedFuture(result);
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static final class AggregatePrepareBarrierStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final java.util.concurrent.atomic.AtomicInteger participantWriters =
                new java.util.concurrent.atomic.AtomicInteger();
        private final CompletableFuture<Void> bothParticipantWriters = new CompletableFuture<>();

        AggregatePrepareBarrierStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean participant =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().value().contains(":participant:"));
            if (!participant) return delegate.write(request, cancellation);
            if (participantWriters.incrementAndGet() == 2) bothParticipantWriters.complete(null);
            return bothParticipantWriters.thenCompose(
                    ignored -> delegate.write(request, cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
