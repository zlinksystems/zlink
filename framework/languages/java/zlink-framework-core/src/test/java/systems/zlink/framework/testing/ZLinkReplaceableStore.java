/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.testing;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;

/** A Store that can be emptied behind its hosts and that records every batch. */
public final class ZLinkReplaceableStore implements ZLinkLocationStore {
    public final List<ZLinkStoreWriteRequest> writes = new CopyOnWriteArrayList<>();

    /** Runs once, before the next batch reaches the Store. */
    public volatile Runnable beforeNextWrite;

    /** The next batch commits, but its reply is lost. */
    public volatile boolean loseNextReply;

    /** Every call fails and changes nothing. */
    public volatile boolean unavailable;

    private volatile ZLinkLocationStore namespace =
            ZLinkInMemoryLocationStoreTestAccess.createEmpty();

    public void empty() {
        namespace = ZLinkInMemoryLocationStoreTestAccess.createEmpty();
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        if (unavailable) return noAnswer();
        return namespace.read(key, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        if (unavailable) return noAnswer();
        writes.add(request);
        var before = beforeNextWrite;
        beforeNextWrite = null;
        if (before != null) before.run();
        var result = namespace.write(request, cancellation);
        if (!loseNextReply) return result;
        loseNextReply = false;
        return result.thenCompose(
                ignored -> CompletableFuture.failedFuture(new IllegalStateException("lost reply")));
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        if (unavailable) return noAnswer();
        return namespace.scan(request, cancellation);
    }

    private static <T> CompletionStage<T> noAnswer() {
        return CompletableFuture.failedFuture(new IllegalStateException("Store unavailable"));
    }

    public List<String> keys() {
        var page =
                (ZLinkStoreScanPageResult)
                        scan(new ZLinkStoreScanRequest("", null, 1_000), () -> false)
                                .toCompletableFuture()
                                .join();
        return page.value().items().stream().map(item -> item.key().value()).toList();
    }

    /** Whether the batch commits only while the Store holds exactly the expected value. */
    public static boolean requires(
            ZLinkStoreWriteRequest request, ZLinkStoreValueCondition expected) {
        return request.conditions().stream()
                .anyMatch(condition -> sameValueCondition(condition, expected));
    }

    private static boolean sameValueCondition(
            ZLinkStoreCondition condition, ZLinkStoreValueCondition expected) {
        return condition instanceof ZLinkStoreValueCondition value
                && value.key().equals(expected.key())
                && Arrays.equals(value.expected(), expected.expected());
    }
}
