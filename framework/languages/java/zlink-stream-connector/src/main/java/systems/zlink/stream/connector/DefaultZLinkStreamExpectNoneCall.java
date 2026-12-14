package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class DefaultZLinkStreamExpectNoneCall implements ZLinkStreamExpectNoneCall {
    private final ZLinkStreamConnector connector;
    private final String name;
    private final ZLinkStreamCallSubmission submission = new ZLinkStreamCallSubmission();
    private Duration window;

    DefaultZLinkStreamExpectNoneCall(ZLinkStreamConnector connector, String name) {
        this.connector = Objects.requireNonNull(connector, "connector");
        this.name = Objects.requireNonNull(name, "name");
    }

    @Override
    public ZLinkStreamExpectNoneCall within(Duration window) {
        if (window == null) {
            throw ZLinkStreamException.validationFailed("window is required");
        }
        if (window.isNegative()) {
            throw ZLinkStreamException.validationFailed("window must not be negative");
        }
        this.window = window;
        return this;
    }

    @Override
    public CompletionStage<Void> submit() {
        if (!submission.tryClaim()) {
            return ZLinkStreamCallSubmission.duplicate();
        }
        Duration window = this.window;
        if (window == null) {
            throw ZLinkStreamException.validationFailed("expectNone requires within(window)");
        }
        if (connector instanceof DefaultZLinkStreamConnector concrete) {
            CompletableFuture<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> waiter =
                    ZLinkStreamExecutionResources.withTimeout(
                            concrete,
                            concrete.awaitMessage(name, ignored -> true).toCompletableFuture(),
                            window.toMillis(),
                            TimeUnit.MILLISECONDS);
            CompletableFuture<Void> result =
                    ZLinkStreamWaitFailure.withCancellation(() -> waiter.cancel(false));
            waiter.whenComplete(
                    (message, error) -> {
                        if (message != null) {
                            ZLinkStreamCleanup.closeMessage(message);
                            //  Spec 32 10.1: every failure of an observation
                            //  surface is ValidationFailed.
                            result.completeExceptionally(
                                    ZLinkStreamException.validationFailed(
                                            "Expected no '"
                                                    + name
                                                    + "' message within "
                                                    + window
                                                    + "."));
                        } else if (error instanceof TimeoutException
                                || (error instanceof CompletionException
                                        && error.getCause() instanceof TimeoutException)) {
                            result.complete(null);
                        } else if (error != null) {
                            result.completeExceptionally(error);
                        } else {
                            result.complete(null);
                        }
                    });
            return result;
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        AutoCloseable subscription =
                connector.on(
                        name,
                        message -> {
                            ZLinkStreamCleanup.closeMessage(message);
                            result.completeExceptionally(
                                    ZLinkStreamException.validationFailed(
                                            "Expected no '"
                                                    + name
                                                    + "' message within "
                                                    + window
                                                    + "."));
                            return CompletableFuture.completedFuture(null);
                        });
        result.whenComplete((ignored, error) -> ZLinkStreamCleanup.close(subscription));
        ZLinkStreamExecutionResources.scheduleTimeout(
                connector,
                result,
                window.toMillis(),
                TimeUnit.MILLISECONDS,
                () -> result.complete(null));
        return result;
    }
}
