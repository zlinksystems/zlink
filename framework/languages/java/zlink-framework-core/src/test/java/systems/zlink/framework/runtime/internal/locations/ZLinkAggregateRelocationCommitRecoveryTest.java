package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.FENCE;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.MEMBER;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.OPEN;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.PRIMARY;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.Fixture;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.PausedCommitProvider;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

final class ZLinkAggregateRelocationCommitRecoveryTest {
    @Test
    void providerCommitAfterRepresentativeCleanup() {
        commitAfterRepresentativeCleanup(provider());
    }

    @Test
    void inMemoryCommitAfterRepresentativeCleanup() {
        commitAfterRepresentativeCleanup(new ZLinkInMemoryLocationRepository());
    }

    @Test
    void providerLostCommitReplyAfterCleanup() {
        lostCommitReplyAfterCleanup(provider());
    }

    @Test
    void inMemoryLostCommitReplyAfterCleanup() {
        lostCommitReplyAfterCleanup(new ZLinkInMemoryLocationRepository());
    }

    @Test
    void providerCommitRequiresTheRepresentativeFence() {
        requiresTheRepresentativeFence(provider());
    }

    @Test
    void inMemoryCommitRequiresTheRepresentativeFence() {
        requiresTheRepresentativeFence(new ZLinkInMemoryLocationRepository());
    }

    @Test
    void providerLostReplyConfirmsTheRecordedAttempt() {
        confirmsTheRecordedAttempt(provider());
    }

    @Test
    void inMemoryLostReplyConfirmsTheRecordedAttempt() {
        confirmsTheRecordedAttempt(new ZLinkInMemoryLocationRepository());
    }

    @Test
    void providerNormalizesTheRemainingParticipantAfterRepresentativeCleanup() {
        var provider = new PausedCommitProvider();
        var store = new ZLinkProviderLocationRepository(provider);
        var fixture = new Fixture(store, true);
        var prepared = fixture.prepare(1, fixture.captured, fixture.target).join();
        var memberKey = ZLinkProviderAuthorityRepository.authorityKey(MEMBER);
        provider.failRow = memberKey;
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED, commit(store, fixture.primary, prepared));
        store.normalizeCommittedMarker(FENCE, fixture.primary, OPEN).toCompletableFuture().join();
        var interrupted =
                assertThrows(
                        CompletionException.class,
                        () ->
                                store.normalizeCommittedMarker(FENCE, MEMBER, OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertEquals("normalization stopped", interrupted.getCause().getCause().getMessage());

        replaceRelocation(fixture, fixture.primary, null).toCompletableFuture().join();
        var representative = fixture.read(fixture.primary);
        assertNull(representative.relocation());
        var memberBefore =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                provider.read(memberKey, OPEN::isCancellationRequested)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        var ownerGeneration = fixture.read(MEMBER).authorityOwnerGeneration();
        assertEquals(
                ZLinkAggregateCommitResult.ALREADY_COMMITTED,
                commit(store, fixture.primary, prepared));
        store.normalizeCommittedMarker(FENCE, MEMBER, OPEN).toCompletableFuture().join();
        var memberAfter =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                provider.read(memberKey, OPEN::isCancellationRequested)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        assertNotEquals(memberBefore.version(), memberAfter.version());
        assertEquals(ownerGeneration, fixture.read(MEMBER).authorityOwnerGeneration());
        assertEquals(representative.storeVersion(), fixture.read(fixture.primary).storeVersion());
        removeProgress(store);
        assertEquals(fixture.targetOwner.ownerId(), fixture.read(MEMBER).ownerId());
    }

    private static void confirmsTheRecordedAttempt(ZLinkLocationRepository store) {
        var intercepted = ZLinkAggregateRelocationCoordinatorTestAccess.interceptingStore(store);
        var fixture = new Fixture(intercepted);
        var first = fixture.prepare(1, fixture.captured, fixture.target).join();
        var second = fixture.prepare(2, fixture.read(PRIMARY), fixture.target).join();
        var lost = new IllegalStateException("commit reply lost");
        ZLinkAggregateRelocationCoordinatorTestAccess.interceptCommit(
                fixture.coordinator,
                submit ->
                        submit.get().thenCompose(ignored -> CompletableFuture.failedFuture(lost)));
        assertEquals(
                FENCE,
                fixture.coordinator
                        .commit(second, List.of(), OPEN)
                        .toCompletableFuture()
                        .join()
                        .fence());
        var rejected = fixture.coordinator.commit(first, List.of(), OPEN).toCompletableFuture();
        assertSame(lost, assertThrows(CompletionException.class, rejected::join).getCause());
    }

    private static ZLinkLocationRepository provider() {
        return new ZLinkProviderLocationRepository(new ZLinkInMemoryLocationStore());
    }

    private static void requiresTheRepresentativeFence(ZLinkLocationRepository store) {
        var fixture = new Fixture(store);
        var first = fixture.prepare(1, fixture.captured, fixture.target).join();
        var second = fixture.prepare(2, fixture.read(PRIMARY), fixture.target).join();
        var current = fixture.read(PRIMARY);
        var member = fixture.read(MEMBER);
        assertAll(
                () -> assertEquals(ZLinkAggregateCommitResult.STALE, commit(store, first)),
                () ->
                        assertEquals(
                                ZLinkAggregateCommitResult.STALE,
                                store.commitAggregate(
                                                FENCE,
                                                List.of(),
                                                OPEN,
                                                MEMBER,
                                                1,
                                                member.storeVersion())
                                        .toCompletableFuture()
                                        .join()),
                () ->
                        assertEquals(
                                ZLinkAggregateCommitResult.STALE,
                                store.commitAggregate(
                                                FENCE,
                                                List.of(),
                                                OPEN,
                                                PRIMARY,
                                                0,
                                                current.storeVersion())
                                        .toCompletableFuture()
                                        .join()),
                () ->
                        assertEquals(
                                ZLinkAggregateCommitResult.STALE,
                                store.commitAggregate(
                                                FENCE,
                                                List.of(),
                                                OPEN,
                                                PRIMARY,
                                                2,
                                                fixture.captured
                                                        .relocation()
                                                        .coordinatorExpectedStoreVersion())
                                        .toCompletableFuture()
                                        .join()),
                () -> assertEquals(current.storeVersion(), fixture.read(PRIMARY).storeVersion()));
        assertEquals(ZLinkAggregateCommitResult.COMMITTED, commit(store, second));
        assertEquals(ZLinkAggregateCommitResult.STALE, commit(store, first));
        assertEquals(ZLinkAggregateCommitResult.ALREADY_COMMITTED, commit(store, second));
    }

    private static void commitAfterRepresentativeCleanup(ZLinkLocationRepository store) {
        var fixture = new Fixture(store);
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var second = fixture.prepare(2, fixture.read(PRIMARY), fixture.target).join();
        assertEquals(ZLinkAggregateCommitResult.COMMITTED, commit(store, second));
        replaceRepresentativeRelocation(fixture, null).toCompletableFuture().join();
        var steady = fixture.read(PRIMARY);
        assertNull(steady.relocation());
        assertUnchangedByCommitRetry(fixture, second, steady);

        var next = nextRelocation(steady);
        replaceRepresentativeRelocation(fixture, next).toCompletableFuture().join();
        var moving = fixture.read(PRIMARY);
        assertEquals(next, moving.relocation());
        assertUnchangedByCommitRetry(fixture, second, moving);

        removeProgress(store);
        assertEquals(ZLinkAggregateCommitResult.STALE, commit(store, second));
    }

    private static void assertUnchangedByCommitRetry(
            Fixture fixture,
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            ZLinkAuthoritySnapshot before) {
        assertAll(
                () ->
                        assertEquals(
                                ZLinkAggregateCommitResult.ALREADY_COMMITTED,
                                commit(fixture.store, prepared)),
                () -> assertEquals(before.storeVersion(), fixture.read(PRIMARY).storeVersion()),
                () ->
                        assertEquals(
                                before.authorityOwnerGeneration(),
                                fixture.read(PRIMARY).authorityOwnerGeneration()),
                () -> assertEquals(before.relocation(), fixture.read(PRIMARY).relocation()));
    }

    private static void lostCommitReplyAfterCleanup(ZLinkLocationRepository store) {
        var intercepted = ZLinkAggregateRelocationCoordinatorTestAccess.interceptingStore(store);
        var fixture = new Fixture(intercepted);
        fixture.prepare(1, fixture.captured, fixture.target).join();
        var second = fixture.prepare(2, fixture.read(PRIMARY), fixture.target).join();
        var lost = new IllegalStateException("commit reply lost");
        ZLinkAggregateRelocationCoordinatorTestAccess.interceptCommit(
                fixture.coordinator,
                submit ->
                        submit.get()
                                .thenCompose(
                                        result -> {
                                            assertEquals(
                                                    ZLinkAggregateCommitResult.COMMITTED, result);
                                            return replaceRepresentativeRelocation(fixture, null)
                                                    .thenCompose(
                                                            ignored ->
                                                                    CompletableFuture.failedFuture(
                                                                            lost));
                                        }));
        assertNotEquals(fixture.owner, fixture.targetOwner);
        var published = fixture.coordinator.commit(second, List.of(), OPEN).toCompletableFuture();
        assertNull(fixture.read(PRIMARY).relocation());
        assertEquals(FENCE, published.join().fence());

        var next = nextRelocation(fixture.read(PRIMARY));
        replaceRepresentativeRelocation(fixture, next).toCompletableFuture().join();
        var representativeBeforeProbe = fixture.read(PRIMARY);
        var memberBeforeProbe = fixture.read(MEMBER);
        ZLinkAggregateRelocationCoordinatorTestAccess.interceptCommit(
                fixture.coordinator, ignored -> CompletableFuture.failedFuture(lost));
        assertEquals(
                FENCE,
                fixture.coordinator
                        .commit(second, List.of(), OPEN)
                        .toCompletableFuture()
                        .join()
                        .fence());
        assertEquals(next, fixture.read(PRIMARY).relocation());
        assertProbePreservedAuthority(fixture, PRIMARY, representativeBeforeProbe);
        assertProbePreservedAuthority(fixture, MEMBER, memberBeforeProbe);

        var wrongDigest = second.inventoryDigest();
        wrongDigest[0] ^= 1;
        var mismatched =
                new ZLinkAggregateRelocationCoordinator.Prepared(
                        second.fence(),
                        second.request(),
                        wrongDigest,
                        second.representativeAuthority());
        var rejectedDigest =
                fixture.coordinator.commit(mismatched, List.of(), OPEN).toCompletableFuture();
        assertSame(lost, assertThrows(CompletionException.class, rejectedDigest::join).getCause());

        removeProgress(store);
        var rejected = fixture.coordinator.commit(second, List.of(), OPEN).toCompletableFuture();
        assertSame(lost, assertThrows(CompletionException.class, rejected::join).getCause());
    }

    private static void assertProbePreservedAuthority(
            Fixture fixture, String key, ZLinkAuthoritySnapshot before) {
        var after = fixture.read(key);
        assertEquals(fixture.targetOwner.ownerId(), after.ownerId());
        assertEquals(fixture.targetOwner.leaseGeneration(), after.ownerLeaseGeneration());
        assertEquals(before.storeVersion(), after.storeVersion());
        assertEquals(before.authorityOwnerGeneration(), after.authorityOwnerGeneration());
    }

    private static ZLinkAuthorityRelocation nextRelocation(ZLinkAuthoritySnapshot steady) {
        return ZLinkAuthorityRelocation.preparing(
                steady, steady, new UUID(0, 99), "00".repeat(32), 1);
    }

    private static CompletionStage<Void> replaceRepresentativeRelocation(
            Fixture fixture, ZLinkAuthorityRelocation relocation) {
        return replaceRelocation(fixture, PRIMARY, relocation);
    }

    private static CompletionStage<Void> replaceRelocation(
            Fixture fixture, String key, ZLinkAuthorityRelocation relocation) {
        return fixture.store
                .normalizeCommittedMarker(FENCE, key, OPEN)
                .thenCompose(ignored -> fixture.store.read(key, OPEN))
                .thenCompose(
                        read -> {
                            var current = assertInstanceOf(ZLinkAuthoritySnapshot.class, read);
                            return fixture.store.compareExchange(
                                    key,
                                    new ZLinkAuthorityExpectFound(current.storeVersion()),
                                    ZLinkAuthorityPut.relocation(current.payload(), relocation),
                                    OPEN);
                        })
                .thenAccept(result -> assertInstanceOf(ZLinkAuthorityStored.class, result));
    }

    private static void removeProgress(ZLinkLocationRepository store) {
        store.normalizeCommittedMarker(FENCE, MEMBER, OPEN).toCompletableFuture().join();
        var progress = store.readAggregateProgress(FENCE, OPEN).toCompletableFuture().join();
        assertTrue(
                store.removeAggregateProgress(FENCE, progress.orElseThrow().storeVersion(), OPEN)
                        .toCompletableFuture()
                        .join());
    }

    private static ZLinkAggregateCommitResult commit(
            ZLinkLocationRepository store, ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        return commit(store, PRIMARY, prepared);
    }

    private static ZLinkAggregateCommitResult commit(
            ZLinkLocationRepository store,
            String primary,
            ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        return store.commitAggregate(
                        FENCE,
                        List.of(),
                        OPEN,
                        primary,
                        prepared.request().targetAttemptGeneration(),
                        prepared.expectedStoreVersion(primary))
                .toCompletableFuture()
                .join();
    }
}
