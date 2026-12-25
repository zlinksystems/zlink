package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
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

    private static Throwable unwrap(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    /**
     * Ends a creation whose answer is lost while its deadline remains: the stored result, or {@code
     * failure} without one (Location runtime §7). A passed deadline or a cancellation ends {@code
     * caller} itself: nothing is read after it, and a read in progress no longer holds the call.
     *
     * @param readWait the longest wait for the Store: the owner lease renew timeout
     * @param decode turns a stored result into the answer of this call
     */
    public static <T> CompletionStage<T> afterLostAnswer(
            ZLinkServiceOperationRegistry operations,
            ZLinkServiceOperationRegistry.Operation<?> caller,
            Throwable failure,
            long deadlineUnixMs,
            Duration readWait,
            Function<ZLinkStoreCancellation, CompletionStage<ZLinkCreationTerminalReadResult>> read,
            Function<byte[], CompletionStage<T>> decode) {
        if (isKind(failure, ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED)) {
            return CompletableFuture.failedFuture(failure);
        }
        ZLinkStoreCancellation cancellation = () -> isEnded(caller, deadlineUnixMs);
        return operations
                .submit(
                        ZLinkServiceOperationIds.next(),
                        readWait,
                        // The call can end while this read waits for its turn.
                        () ->
                                cancellation.isCancellationRequested()
                                        ? CompletableFuture.failedFuture(failure)
                                        : read.apply(cancellation),
                        ignored -> {})
                .handle(
                        (stored, readFailure) -> {
                            // The Store can answer before the timer of the call runs.
                            if (System.currentTimeMillis() >= deadlineUnixMs) {
                                return CompletableFuture.<T>failedFuture(exceeded(failure));
                            }
                            if (isEnded(caller, deadlineUnixMs)) {
                                return CompletableFuture.<T>failedFuture(failure);
                            }
                            if (stored instanceof ZLinkCreationTerminalFound found) {
                                return decodeStored(found.terminalEnvelope(), decode);
                            }
                            Throwable cause = unwrap(readFailure);
                            return CompletableFuture.<T>failedFuture(
                                    isKind(cause, ZLinkFrameworkErrorKind.DATA_LOST)
                                            ? cause
                                            : failure);
                        })
                .thenCompose(answer -> answer);
    }

    private static <T> CompletionStage<T> decodeStored(
            byte[] envelope, Function<byte[], CompletionStage<T>> decode) {
        return CompletableFuture.completedFuture(envelope)
                .thenCompose(decode)
                .exceptionallyCompose(
                        error -> {
                            Throwable cause = unwrap(error);
                            // The wire codec refuses malformed bytes with this exception.
                            boolean damaged =
                                    cause instanceof IllegalArgumentException
                                            || cause.getCause() instanceof IllegalArgumentException;
                            return CompletableFuture.failedFuture(
                                    damaged
                                            ? new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.DATA_LOST,
                                                    "Stored creation result could not be decoded.",
                                                    cause)
                                            : cause);
                        });
    }

    private static boolean isKind(Throwable cause, ZLinkFrameworkErrorKind kind) {
        return cause instanceof ZLinkFrameworkException failure && failure.kind() == kind;
    }

    public static final class ApplicationFailure extends RuntimeException {
        public ApplicationFailure(Throwable cause) {
            super(cause);
        }
    }

    public static boolean isEnded(
            ZLinkServiceOperationRegistry.Operation<?> caller, long deadlineUnixMs) {
        return isEnded(caller, deadlineUnixMs, System::currentTimeMillis);
    }

    public static boolean isEnded(
            ZLinkServiceOperationRegistry.Operation<?> caller,
            long deadlineUnixMs,
            LongSupplier currentTimeMillis) {
        return caller.isEnded() || currentTimeMillis.getAsLong() >= deadlineUnixMs;
    }

    public static <T> CompletionStage<T> ended(
            ZLinkServiceOperationRegistry.Operation<?> caller, long deadlineUnixMs) {
        return ended(caller, deadlineUnixMs, System::currentTimeMillis);
    }

    public static <T> CompletionStage<T> ended(
            ZLinkServiceOperationRegistry.Operation<?> caller,
            long deadlineUnixMs,
            LongSupplier currentTimeMillis) {
        return CompletableFuture.failedFuture(
                currentTimeMillis.getAsLong() >= deadlineUnixMs
                        ? exceeded(null)
                        : new CancellationException("Object creation request cancelled"));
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
