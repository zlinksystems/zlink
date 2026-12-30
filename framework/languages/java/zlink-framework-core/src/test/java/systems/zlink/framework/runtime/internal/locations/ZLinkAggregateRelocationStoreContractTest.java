package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.FENCE;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.MEMBER;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.OPEN;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.PRIMARY;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.Fixture;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

final class ZLinkAggregateRelocationStoreContractTest {
    @Test
    void providerActorOnlyUsesCanonicalRepresentative() {
        actorOnlyUsesCanonicalRepresentative(provider());
    }

    @Test
    void inMemoryActorOnlyUsesCanonicalRepresentative() {
        actorOnlyUsesCanonicalRepresentative(new ZLinkInMemoryLocationStore());
    }

    private static void actorOnlyUsesCanonicalRepresentative(ZLinkLocationRepository store) {
        var fixture = new Fixture(store, true);
        var prepared = fixture.prepare(1, fixture.captured, fixture.target).join();
        assertEquals(MEMBER, prepared.request().participants().getFirst().authorityKey());
        assertEquals(
                FENCE,
                fixture.coordinator
                        .commit(prepared, List.of(), OPEN)
                        .toCompletableFuture()
                        .join()
                        .fence());
        assertEquals(fixture.targetOwner.ownerId(), fixture.read(fixture.primary).ownerId());
        assertEquals(fixture.targetOwner.ownerId(), fixture.read(MEMBER).ownerId());
    }

    @Test
    void providerAbortExposesPhysicalVersionsAndClearsRelocations() {
        abortAuthorityProjection(provider(), false);
    }

    @Test
    void inMemoryAbortRestoresUnchangedAuthorities() {
        abortAuthorityProjection(new ZLinkInMemoryLocationStore(), true);
    }

    private static void abortAuthorityProjection(
            ZLinkLocationRepository store, boolean restoresSource) {
        var fixture = new Fixture(store);
        var primary = fixture.read(PRIMARY);
        var member = fixture.read(MEMBER);
        fixture.prepare(1, fixture.captured, fixture.target).join();
        fixture.prepare(2, fixture.read(PRIMARY), fixture.target).join();
        var preparedPrimary = fixture.read(PRIMARY);
        var preparedMember = fixture.read(MEMBER);
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                store.abortAggregate(FENCE, OPEN).toCompletableFuture().join());
        assertAbortProjection(primary, preparedPrimary, fixture.read(PRIMARY), restoresSource);
        assertAbortProjection(member, preparedMember, fixture.read(MEMBER), restoresSource);
    }

    private static void assertAbortProjection(
            ZLinkAuthoritySnapshot source,
            ZLinkAuthoritySnapshot prepared,
            ZLinkAuthoritySnapshot after,
            boolean restoresSource) {
        assertAll(
                () -> assertEquals(source.ownerId(), after.ownerId()),
                () ->
                        assertEquals(
                                source.authorityOwnerGeneration(),
                                after.authorityOwnerGeneration()),
                () -> assertEquals(0, after.aggregateGeneration()));
        if (restoresSource) {
            assertEquals(source.relocation(), after.relocation());
            assertEquals(source.storeVersion(), after.storeVersion());
        } else {
            assertNull(after.relocation());
            assertNotEquals(source.storeVersion(), after.storeVersion());
        }
    }

    @Test
    void providerRejectsReplacementOnANonRepresentative() {
        rejectsReplacementOnANonRepresentative(provider());
    }

    @Test
    void inMemoryRejectsReplacementOnANonRepresentative() {
        rejectsReplacementOnANonRepresentative(new ZLinkInMemoryLocationStore());
    }

    private static void rejectsReplacementOnANonRepresentative(ZLinkLocationRepository store) {
        var fixture = new Fixture(store);
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var member = fixture.read(MEMBER);
        var replacement =
                member.relocation()
                        .forPreparedTarget(
                                fixture.targetOwner,
                                fixture.target.rid(),
                                fixture.target.lifecycleGeneration(),
                                2);
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                store.compareExchange(
                                MEMBER,
                                new ZLinkAuthorityExpectFound(member.storeVersion()),
                                ZLinkAuthorityPut.relocation(member.payload(), replacement),
                                OPEN)
                        .toCompletableFuture()
                        .join());
        assertEquals(member.relocation(), fixture.read(MEMBER).relocation());
        assertEquals(member.storeVersion(), fixture.read(MEMBER).storeVersion());
    }

    @Test
    void memberRelocationEndsWithItsAbortedAggregateEvenBeforeTheMarkerIsRemoved() {
        var scans = new InterruptedScanStore();
        var store = new ZLinkProviderLocationRepository(scans);
        var fixture = new Fixture(store);
        var source = fixture.read(MEMBER);
        fixture.prepare(1, fixture.captured, fixture.target).join();
        assertNotEquals(0, fixture.read(MEMBER).aggregateGeneration(), "open aggregate");

        // The root is aborted first; the scan that removes the markers does not run.
        scans.interrupted = true;
        Throwable interruption =
                assertThrows(
                        CompletionException.class,
                        () -> store.abortAggregate(FENCE, OPEN).toCompletableFuture().join());
        while (interruption.getCause() != null) interruption = interruption.getCause();
        assertEquals("authority scan interrupted", interruption.getMessage());
        scans.interrupted = false;
        var marked = fixture.read(MEMBER);
        assertAbortedMember(source, marked);

        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                store.abortAggregate(FENCE, OPEN).toCompletableFuture().join());
        var cleared = fixture.read(MEMBER);
        assertNotEquals(marked.storeVersion(), cleared.storeVersion(), "the marker was left");
        assertAbortedMember(source, cleared);
    }

    private static void assertAbortedMember(
            ZLinkAuthoritySnapshot source, ZLinkAuthoritySnapshot member) {
        String state =
                "phase="
                        + (member.relocation() == null ? null : member.relocation().phase())
                        + ", open aggregate generation="
                        + member.aggregateGeneration();
        assertAll(
                () -> assertNull(member.relocation(), state),
                () -> assertEquals(0, member.aggregateGeneration(), state),
                () -> assertTrue(source.sameIncarnation(member), state),
                () ->
                        assertEquals(
                                source.ownerLeaseGeneration(),
                                member.ownerLeaseGeneration(),
                                state),
                () -> assertArrayEquals(source.payload(), member.payload(), state),
                () -> assertEquals(source.allocation(), member.allocation(), state));
    }

    /** Interrupts only the scan of authority rows; every write first scans isolation markers. */
    private static final class InterruptedScanStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryProviderLocationStore();
        volatile boolean interrupted;

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return interrupted && request.prefix().equals("authority\0")
                    ? CompletableFuture.failedFuture(
                            new IllegalStateException("authority scan interrupted"))
                    : inner.scan(request, cancellation);
        }
    }

    private static ZLinkLocationRepository provider() {
        return new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore());
    }
}
