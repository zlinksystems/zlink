package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

/** Decides and initializes the Location Store format marker before any other write (Store §8.2). */
final class ZLinkLocationStoreFormat {
    static final ZLinkStoreKey FLOOR = new ZLinkStoreKey("zlink:v12:generation-floor");

    private static final ZLinkStoreKey FORMAT = new ZLinkStoreKey("zlink:v12:format");
    private static final byte[] SINGLE_STORE = "single-store".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EARLIER_VERSION = "converted".getBytes(StandardCharsets.UTF_8);

    private final ZLinkLocationStore provider;
    private final ZLinkStoreCancellation cancellation;
    private final ZLinkStoreIdRecord storeIds;
    private final ZLinkStoreId storeId;
    private boolean writeFailed;

    ZLinkLocationStoreFormat(
            ZLinkLocationStore provider,
            ZLinkStoreCancellation cancellation,
            ZLinkStoreIdRecord storeIds,
            ZLinkStoreId storeId) {
        this.provider = provider;
        this.cancellation = cancellation;
        this.storeIds = storeIds;
        this.storeId = storeId;
    }

    /** Called once for each instance. */
    CompletionStage<ZLinkStoreFormatResult> convert() {
        return decide().handle(
                        (ignored, failure) -> {
                            if (failure == null) return ZLinkStoreFormatResult.READY;
                            if (unwrap(failure) instanceof StoreChanged)
                                return ZLinkStoreFormatResult.STORE_CHANGED;
                            throw new CompletionException(unwrap(failure));
                        });
    }

    /**
     * The table of Store §8.2, the only place that reads the format value. True for the current
     * format and false when the Store has none yet. Any other value stops the startup before this
     * host writes anything.
     */
    private static boolean current(ZLinkStoreReadResult format) {
        if (!(format instanceof ZLinkStoreReadFound found)) return false;
        byte[] value = found.value().bytes();
        if (Arrays.equals(SINGLE_STORE, value)) return true;
        if (Arrays.equals(EARLIER_VERSION, value))
            throw new ZLinkConfigurationException(
                    "The Location Store was used by Framework 0.36 or earlier. Stop every server,"
                            + " empty the store, and start again.");
        throw new ZLinkConfigurationException("Unrecognized Location Store format");
    }

    /** A Store ID is created only in a Store that this version may write (Store §8.1). */
    static CompletionStage<Void> requireWritable(
            ZLinkLocationStore provider, ZLinkStoreCancellation cancellation) {
        return provider.read(FORMAT, cancellation).thenAccept(ZLinkLocationStoreFormat::current);
    }

    private CompletionStage<Void> decide() {
        return read(FORMAT)
                .thenCompose(
                        format ->
                                current(format)
                                        ? CompletableFuture.completedFuture(null)
                                        : putFormat());
    }

    /**
     * Writes {@code single-store} only when {@code zlink:v12:format} is missing and the Store still
     * holds the remembered Store ID (Store §8.2). After a conflict or the first lost response, the
     * Store ID and format key are read again to decide.
     */
    private CompletionStage<Void> putFormat() {
        if (cancellation.isCancellationRequested()) return cancelled();
        var request =
                new ZLinkStoreWriteRequest(
                        List.of(
                                new ZLinkStoreMissingCondition(FORMAT),
                                ZLinkStoreIdRecord.condition(storeId)),
                        List.of(new ZLinkStorePut(FORMAT, SINGLE_STORE, null)));
        return provider.write(request, cancellation)
                .<CompletionStage<Void>>handle(
                        (result, failure) -> {
                            if (failure != null) {
                                Throwable cause = unwrap(failure);
                                if (!(cause instanceof ZLinkLocationStoreFailure) || writeFailed)
                                    return CompletableFuture.failedFuture(cause);
                                writeFailed = true;
                            } else if (result instanceof ZLinkStoreWriteApplied) {
                                return CompletableFuture.completedFuture(null);
                            } else if (!(result instanceof ZLinkStoreWriteConflict)) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkConfigurationException(
                                                "Location Store rejected format key "
                                                        + FORMAT.value()));
                            }
                            return redecide();
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Void> redecide() {
        if (cancellation.isCancellationRequested()) return cancelled();
        return storeIds.isCurrent(storeId, cancellation)
                .thenComposeAsync(
                        current -> {
                            if (!current) throw new StoreChanged();
                            return decide();
                        },
                        ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private static <T> CompletionStage<T> cancelled() {
        return CompletableFuture.failedFuture(
                new CancellationException("Location Store format check cancelled"));
    }

    private CompletionStage<ZLinkStoreReadResult> read(ZLinkStoreKey key) {
        if (cancellation.isCancellationRequested()) return cancelled();
        return provider.read(key, cancellation);
    }

    private static final class StoreChanged extends RuntimeException {
        StoreChanged() {
            super("The Location Store no longer holds the remembered Store ID", null, false, false);
        }
    }

    static byte[] encodeCounter(long value) {
        return Long.toString(value).getBytes(StandardCharsets.UTF_8);
    }

    static long decodeCounter(byte[] bytes) {
        String text = new String(bytes, StandardCharsets.UTF_8);
        long value = Long.parseLong(text);
        if (value >= 0 && Long.toString(value).equals(text)) return value;
        throw new NumberFormatException("invalid counter decimal");
    }

    static long decodeGeneration(byte[] bytes) {
        try {
            long value = decodeCounter(bytes);
            if (value != 0) return value;
            throw new NumberFormatException("outside generation range");
        } catch (NumberFormatException failure) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    "Location Store counter is invalid",
                    failure);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        return failure instanceof CompletionException completion && completion.getCause() != null
                ? completion.getCause()
                : failure;
    }
}
