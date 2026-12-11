package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
                    Throwable cause = error;
                    while (cause instanceof CompletionException && cause.getCause() != null) {
                        cause = cause.getCause();
                    }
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
        if (!completion.isDone()) {
            var timeout =
                    ZLinkExecutionSubmission.scheduleAfter(
                            () -> completion.completeExceptionally(exceeded(null)),
                            Math.max(0, deadlineUnixMs - System.currentTimeMillis()),
                            TimeUnit.MILLISECONDS);
            completion.whenComplete((result, failure) -> timeout.cancel(false));
        }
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
                    Throwable cause = failure;
                    while (cause instanceof CompletionException && cause.getCause() != null) {
                        cause = cause.getCause();
                    }
                    return CompletableFuture.failedFuture(
                            isCancellation(cause) ? cause : new ApplicationFailure(cause));
                });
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
