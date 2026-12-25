package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

public final class ZLinkObjectCreationDeadline {
    private ZLinkObjectCreationDeadline() {}

    public static <T> CompletionStage<T> classify(
            CompletionStage<T> creation, long deadlineUnixMs) {
        return classify(creation, deadlineUnixMs, System::currentTimeMillis);
    }

    public static <T> CompletionStage<T> classify(
            CompletionStage<T> creation, long deadlineUnixMs, LongSupplier currentTimeMillis) {
        return creation.exceptionallyCompose(
                error -> {
                    Throwable cause = unwrap(error);
                    if ((cause instanceof CancellationException
                                    || cause instanceof TimeoutException)
                            && currentTimeMillis.getAsLong() >= deadlineUnixMs) {
                        return CompletableFuture.failedFuture(exceeded(cause));
                    }
                    return CompletableFuture.failedFuture(cause);
                });
    }

    public static <T> CompletionStage<T> runWithinDeadline(
            long deadlineUnixMs, Supplier<CompletionStage<T>> callback) {
        if (System.currentTimeMillis() >= deadlineUnixMs) {
            return CompletableFuture.failedFuture(exceeded(null));
        }
        CompletionStage<T> started;
        try {
            started = callback.get();
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        if (deadlineUnixMs == Long.MAX_VALUE) {
            return started;
        }
        var completion = new CompletableFuture<T>();
        // The callback can settle after the deadline before the timer turn is scheduled.
        started.whenComplete(
                (value, failure) -> {
                    if (System.currentTimeMillis() >= deadlineUnixMs) {
                        completion.completeExceptionally(exceeded(failure));
                    } else if (failure != null) {
                        completion.completeExceptionally(failure);
                    } else {
                        completion.complete(value);
                    }
                });
        ZLinkExecutionSubmission.scheduleAt(
                Instant.ofEpochMilli(deadlineUnixMs),
                completion,
                () -> completion.completeExceptionally(exceeded(null)));
        return completion;
    }

    public static <T> CompletionStage<T> invokeApplication(
            long deadlineUnixMs, Supplier<CompletionStage<T>> callback) {
        var stage = ZLinkHandlerStages.fromStageSupplier(callback);
        if (deadlineUnixMs == Long.MAX_VALUE) {
            return stage;
        }
        return stage.exceptionallyCompose(
                failure -> {
                    Throwable cause = unwrap(failure);
                    return CompletableFuture.failedFuture(
                            isCancellation(cause) ? cause : new ApplicationFailure(cause));
                });
    }

    /**
     * Ends a creation call. A deadline that passes after the request was sent means that its answer
     * is lost, so the call reads the stored result once and keeps its own failure without one
     * (Location runtime §7). A Store that does not answer holds the call no longer than one lease
     * renewal may take.
     *
     * @param sent whether the request was handed to a target
     * @param decode turns a stored result into the answer of this call
     */
    public static <T> CompletableFuture<T> endWithStoredResult(
            ZLinkServiceOperationRegistry operations,
            CompletableFuture<T> submitted,
            BooleanSupplier sent,
            Supplier<CompletionStage<ZLinkCreationTerminalReadResult>> read,
            Function<byte[], CompletionStage<T>> decode) {
        return endWithStoredResult(
                operations,
                submitted,
                sent,
                read,
                decode,
                ZLinkServiceRuntimeRules.OWNER_LEASE_RENEW_TIMEOUT);
    }

    static <T> CompletableFuture<T> endWithStoredResult(
            ZLinkServiceOperationRegistry operations,
            CompletableFuture<T> submitted,
            BooleanSupplier sent,
            Supplier<CompletionStage<ZLinkCreationTerminalReadResult>> read,
            Function<byte[], CompletionStage<T>> decode,
            Duration readWait) {
        var result = ZLinkCompletionBridge.<T>newCancellationFuture();
        ZLinkCompletionBridge.forwardCancellationOnly(result, submitted);
        submitted.whenComplete(
                (value, failure) -> {
                    if (failure == null) {
                        result.complete(value);
                        return;
                    }
                    Throwable cause = unwrap(failure);
                    if (!isKind(cause, ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED)
                            || !sent.getAsBoolean()) {
                        result.completeExceptionally(cause);
                        return;
                    }
                    // The registry bounds the read and completes the caller off the Store's thread.
                    operations
                            .submit(ZLinkServiceOperationIds.next(), readWait, read, ignored -> {})
                            .whenComplete(
                                    (stored, readFailure) -> {
                                        if (stored instanceof ZLinkCreationTerminalFound found) {
                                            settle(result, found.terminalEnvelope(), decode);
                                            return;
                                        }
                                        Throwable readCause = unwrap(readFailure);
                                        result.completeExceptionally(
                                                isKind(readCause, ZLinkFrameworkErrorKind.DATA_LOST)
                                                        ? readCause
                                                        : cause);
                                    });
                });
        return result;
    }

    private static <T> void settle(
            CompletableFuture<T> result,
            byte[] envelope,
            Function<byte[], CompletionStage<T>> decode) {
        CompletableFuture.completedFuture(envelope)
                .thenCompose(decode)
                .whenComplete(
                        (value, failure) -> {
                            if (failure == null) result.complete(value);
                            else result.completeExceptionally(unwrap(failure));
                        });
    }

    private static boolean isKind(Throwable cause, ZLinkFrameworkErrorKind kind) {
        return cause instanceof ZLinkFrameworkException failure && failure.kind() == kind;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    public static final class ApplicationFailure extends RuntimeException {
        public ApplicationFailure(Throwable cause) {
            super(cause);
        }
    }

    public static boolean isCancellation(Throwable cause) {
        return cause instanceof CancellationException
                || (cause instanceof ZLinkFrameworkException failure
                        && (failure.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED
                                || failure.kind() == ZLinkFrameworkErrorKind.SHUTTING_DOWN));
    }

    public static ZLinkFrameworkException exceeded(Throwable cause) {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                "Object creation deadline expired",
                cause);
    }
}
