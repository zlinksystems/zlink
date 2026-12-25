/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** The durable Store ID of one Location Store namespace (Location Store §8.1). */
final class ZLinkStoreIdRecord {
    static final ZLinkStoreKey KEY = new ZLinkStoreKey("store-id");

    private final ZLinkLocationStore provider;

    ZLinkStoreIdRecord(ZLinkLocationStore provider) {
        this.provider = Objects.requireNonNull(provider, "provider");
    }

    /** Binds a batch to the namespace. A Store built again can issue the same version. */
    static ZLinkStoreCondition condition(ZLinkStoreId id) {
        return new ZLinkStoreValueCondition(KEY, id.bytes());
    }

    CompletionStage<Optional<ZLinkStoreId>> read(ZLinkStoreCancellation cancellation) {
        return provider.read(KEY, cancellation)
                .thenApply(
                        read ->
                                read instanceof ZLinkStoreReadFound found
                                        ? Optional.of(decode(found.value().bytes()))
                                        : Optional.empty());
    }

    /**
     * Only a process that remembers no Store ID may call this (Location runtime §5.1). A new Store
     * ID is the first write of a host, so the Store format is decided before it.
     */
    CompletionStage<ZLinkStoreId> readOrCreate(ZLinkStoreCancellation cancellation) {
        return read(cancellation)
                .thenCompose(
                        known ->
                                known.isPresent()
                                        ? CompletableFuture.completedFuture(known.get())
                                        : ZLinkLocationStoreFormat.requireWritable(
                                                        provider, cancellation)
                                                .thenCompose(ignored -> create(cancellation)));
    }

    /** False when the namespace holds another Store ID or none. */
    CompletionStage<Boolean> isCurrent(
            ZLinkStoreId remembered, ZLinkStoreCancellation cancellation) {
        return read(cancellation).thenApply(current -> current.equals(Optional.of(remembered)));
    }

    private CompletionStage<ZLinkStoreId> create(ZLinkStoreCancellation cancellation) {
        var request =
                new ZLinkStoreWriteRequest(
                        List.of(new ZLinkStoreMissingCondition(KEY)),
                        List.of(new ZLinkStorePut(KEY, ZLinkStoreId.random().bytes(), null)));
        // The stored value decides whether this write, a concurrent host or a lost reply won.
        return CompletableFuture.completedFuture(request)
                .thenCompose(batch -> provider.write(batch, cancellation))
                .handle(
                        (result, failure) ->
                                read(cancellation)
                                        .thenApply(
                                                stored ->
                                                        stored.orElseThrow(
                                                                () -> notCreated(failure))))
                .thenCompose(stage -> stage);
    }

    private static RuntimeException notCreated(Throwable failure) {
        return failure instanceof RuntimeException original
                ? original
                : new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "Location Store did not keep the created Store ID",
                        failure);
    }

    private static ZLinkStoreId decode(byte[] bytes) {
        try {
            return ZLinkStoreId.of(bytes);
        } catch (IllegalArgumentException damaged) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    "Unreadable Location Store ID, Store key=" + KEY.value(),
                    damaged);
        }
    }
}
