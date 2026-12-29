package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

final class ZLinkTargetRelocationReplies {
    private static final ZLinkStoreCancellation OPEN = () -> false;

    private final ZLinkAggregateRelocationCoordinator coordinator;
    private final ZLinkLocationRepository locations;
    private final ZLinkLocationOwnerToken writer;
    private final Consumer<Runnable> resubmit;
    private final List<ZLinkRelocationReplyRow> acceptedRows;

    ZLinkTargetRelocationReplies(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkLocationRepository locations,
            Consumer<Runnable> resubmit,
            List<ZLinkRelocationReplyRow> acceptedRows) {
        this.coordinator = coordinator;
        this.locations = locations;
        this.resubmit = resubmit;
        writer =
                new ZLinkLocationOwnerToken(
                        request.targetOwnerId(), request.targetOwnerLeaseGeneration());
        this.acceptedRows = List.copyOf(acceptedRows);
    }

    List<ZLinkRelocationReplyRow> acceptedRows() {
        return acceptedRows;
    }

    CompletionStage<Void> complete(
            ZLinkRelocationReplyRow result,
            Supplier<ZLinkRelocationReplyRow> failure,
            Function<ZLinkRelocationReplyRow, CompletionStage<State>> send) {
        var bounded = result.boundedResult(failure);
        return retry(() -> locations.updateRelocationReply(bounded, OPEN))
                .thenCompose(stored -> retry(() -> deliver(stored, send)));
    }

    private CompletionStage<Void> deliver(
            ZLinkRelocationReplyRow stored,
            Function<ZLinkRelocationReplyRow, CompletionStage<State>> send) {
        if (stored.terminal()) return CompletableFuture.completedFuture(null);
        var source = stored.source();
        CompletionStage<State> delivery =
                locations
                        .readOwnerLease(source.ownerId())
                        .thenCompose(
                                lease ->
                                        lease instanceof ZLinkOwnerLeaseFound found
                                                        && found.isLiveFor(
                                                                source.ownerId(),
                                                                source.leaseGeneration())
                                                ? send.apply(stored)
                                                : CompletableFuture.completedFuture(
                                                        State.SOURCE_LEASE_EXPIRED));
        return delivery.handle(
                        (state, failure) -> {
                            if (failure == null) {
                                return retry(
                                                () ->
                                                        locations.updateRelocationReply(
                                                                stored.withState(state), OPEN))
                                        .thenApply(ignored -> (Void) null);
                            }
                            Throwable cause = unwrap(failure);
                            if (isUnavailable(cause)) {
                                return CompletableFuture.<Void>failedFuture(cause);
                            }
                            return retry(
                                            () ->
                                                    locations.updateRelocationReply(
                                                            stored.withState(
                                                                    State.ALREADY_TERMINAL),
                                                            OPEN))
                                    .thenCompose(
                                            ignored -> CompletableFuture.<Void>failedFuture(cause));
                        })
                .thenCompose(Function.identity());
    }

    private <T> CompletionStage<T> retry(Supplier<CompletionStage<T>> operation) {
        var result = new CompletableFuture<T>();
        attempt(operation, result);
        return result;
    }

    private <T> void attempt(Supplier<CompletionStage<T>> operation, CompletableFuture<T> result) {
        CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> operation.get())
                .whenComplete(
                        (value, failure) -> {
                            if (failure == null) {
                                result.complete(value);
                                return;
                            }
                            Throwable cause = unwrap(failure);
                            if (isUnavailable(cause)) {
                                resubmit.accept(
                                        () -> {
                                            if (coordinator.holdsOwnerLease(writer)) {
                                                attempt(operation, result);
                                            } else {
                                                result.completeExceptionally(cause);
                                            }
                                        });
                            } else {
                                result.completeExceptionally(cause);
                            }
                        });
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private static boolean isUnavailable(Throwable cause) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable current = cause;
                current != null && visited.add(current);
                current = current.getCause()) {
            if (current instanceof ZLinkFrameworkException framework
                    && (framework.kind() == ZLinkFrameworkErrorKind.UNAVAILABLE
                            || framework.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED)) {
                return true;
            }
            if (current instanceof IOException || current instanceof TimeoutException) {
                return true;
            }
            if (current instanceof ZlinkSubmitException submit
                    && (submit.getResult() == SubmitResult.BACKPRESSURED
                            || submit.getResult() == SubmitResult.NOT_CONNECTED
                            || submit.getResult() == SubmitResult.NOT_FOUND)) {
                return true;
            }
        }
        return false;
    }
}
