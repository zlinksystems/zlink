package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.FENCE;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.MEMBER;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.OPEN;
import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.PRIMARY;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationAttemptTest.Fixture;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.util.List;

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
    void providerAbortExposesPhysicalVersionsAndPreparedRelocations() {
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
            assertEquals(prepared.relocation(), after.relocation());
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

    private static ZLinkLocationRepository provider() {
        return new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore());
    }
}
