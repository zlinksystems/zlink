/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

/** Location Store §8.1 and Location runtime §5.1: one namespace has one Store ID. */
final class ZLinkStoreIdTest {
    private static final ZLinkStoreKey KEY = new ZLinkStoreKey("store-id");
    private static final Duration TTL = Duration.ofSeconds(30);

    private final ZLinkReplaceableStore store = new ZLinkReplaceableStore();
    private final ZLinkProviderLocationRepository repository =
            new ZLinkProviderLocationRepository(store);

    @Test
    void theFirstHostCreatesTheIdThatLaterHostsRead() {
        var created = join(repository);
        assertEquals(created, join(new ZLinkProviderLocationRepository(store)));
        assertEquals(created, storedId());
        assertEquals(1, store.writes.size());

        store.empty();
        assertNotEquals(created, join(new ZLinkProviderLocationRepository(store)));
    }

    @Test
    void hostsThatStartTogetherUseTheIdThatWasStoredFirst() {
        var first = new AtomicReference<ZLinkStoreId>();
        store.beforeNextWrite = () -> first.set(join(new ZLinkProviderLocationRepository(store)));
        var joined = join(repository);
        assertEquals(first.get(), joined);
        assertEquals(storedId(), joined);
        assertEquals(2, store.writes.size());
    }

    @Test
    void aLostCreationReplyIsConfirmedByReading() {
        store.loseNextReply = true;
        var joined = join(repository);
        assertEquals(storedId(), joined);
        assertEquals(1, store.writes.size());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 15, 17})
    void anIdOfAnotherLengthIsDamagedData(int length) {
        put(KEY, new byte[length]);
        var failure =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        assertThrows(CompletionException.class, () -> join(repository)).getCause());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, failure.kind());
        assertTrue(failure.getMessage().contains("store-id"), failure.getMessage());
    }

    @Test
    void formatInitializationRequiresTheRememberedId() {
        var id = join(repository);
        store.writes.clear();

        assertEquals(ZLinkStoreFormatResult.READY, convert(id));

        assertEquals(1, store.writes.size());
        assertTrue(
                ZLinkReplaceableStore.requires(store.writes.getFirst(), required(id)),
                () -> "without the Store ID: " + store.writes.getFirst().mutations());
    }

    @Test
    void aStoreEmptiedBeforeFormatInitializationIsReportedAndStaysEmpty() {
        var id = join(repository);
        store.beforeNextWrite = store::empty;

        assertEquals(ZLinkStoreFormatResult.STORE_CHANGED, convert(id));
        assertEquals(List.of(), store.keys());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aClaimInAnEmptiedStoreIsReportedAndWritesNothing(boolean joinedByAnotherHost) {
        var id = join(repository);
        store.beforeNextWrite =
                () -> {
                    store.empty();
                    if (joinedByAnotherHost) join(new ZLinkProviderLocationRepository(store));
                };

        assertInstanceOf(ZLinkOwnerLeaseClaimStoreChanged.class, claim(id));
        assertEquals(joinedByAnotherHost ? List.of("store-id") : List.of(), store.keys());
    }

    @Test
    void aClaimThatLosesARaceIsNotAStoreChange() {
        var id = join(repository);
        store.beforeNextWrite =
                () ->
                        assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                await(
                                        new ZLinkProviderLocationRepository(store)
                                                .claimOwnerLease("other", TTL)));
        assertInstanceOf(ZLinkOwnerLeaseClaimed.class, claim(id));
        assertInstanceOf(ZLinkOwnerLeaseClaimConflict.class, claim(id));
    }

    @Test
    void renewalAndReleaseDoNotRequireTheId() {
        var id = join(repository);
        var token = assertInstanceOf(ZLinkOwnerLeaseClaimed.class, claim(id)).token();
        assertTrue(ZLinkReplaceableStore.requires(store.writes.getLast(), required(id)));
        store.writes.clear();

        assertInstanceOf(
                ZLinkOwnerLeaseRenewed.class, await(repository.renewOwnerLease(token, TTL)));
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED, await(repository.releaseOwnerLease(token)));
        assertEquals(2, store.writes.size());
        for (var batch : store.writes)
            assertFalse(ZLinkReplaceableStore.requires(batch, required(id)));
    }

    private void put(ZLinkStoreKey key, byte[] value) {
        await(
                store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(key, value, null))),
                        () -> false));
        store.writes.clear();
    }

    private ZLinkStoreId storedId() {
        return ZLinkStoreId.of(
                assertInstanceOf(ZLinkStoreReadFound.class, await(store.read(KEY, () -> false)))
                        .value()
                        .bytes());
    }

    private static ZLinkStoreValueCondition required(ZLinkStoreId id) {
        return new ZLinkStoreValueCondition(KEY, id.bytes());
    }

    private static ZLinkStoreId join(ZLinkProviderLocationRepository repository) {
        return await(repository.readOrCreateStoreId(() -> false));
    }

    private ZLinkStoreFormatResult convert(ZLinkStoreId id) {
        return await(repository.convertStoreFormat(id, () -> false));
    }

    private ZLinkOwnerLeaseClaimResult claim(ZLinkStoreId id) {
        return await(
                repository.claimOwnerLease(
                        "owner", TTL, id, ignored -> CompletableFuture.completedFuture(null)));
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }
}
