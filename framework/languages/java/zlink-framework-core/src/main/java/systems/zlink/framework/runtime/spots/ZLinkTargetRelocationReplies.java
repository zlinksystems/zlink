package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkJoinDiag;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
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
        String label =
                "op="
                        + bounded.operationId()
                        + " route="
                        + bounded.replyRouteId()
                        + " reloc="
                        + bounded.relocationId();
        ZLinkJoinDiag.record("reply.storePendingStart", label + " state=" + bounded.state());
        return retry(() -> locations.updateRelocationReply(bounded, OPEN), label + " step=pending")
                .whenComplete(
                        (stored, err) ->
                                ZLinkJoinDiag.record(
                                        "reply.storePendingEnd",
                                        label
                                                + " state="
                                                + (stored == null ? "null" : stored.state())
                                                + " err="
                                                + ZLinkJoinDiag.describeError(err)))
                .thenCompose(
                        stored ->
                                retry(() -> deliver(stored, send, label), label + " step=deliver"));
    }

    private CompletionStage<Void> deliver(
            ZLinkRelocationReplyRow stored,
            Function<ZLinkRelocationReplyRow, CompletionStage<State>> send,
            String label) {
        if (stored.terminal()) {
            ZLinkJoinDiag.record(
                    "reply.deliverAlreadyTerminal", label + " state=" + stored.state());
            return CompletableFuture.completedFuture(null);
        }
        var source = stored.source();
        return locations
                .readOwnerLease(source.ownerId())
                .thenCompose(
                        lease -> {
                            boolean live =
                                    lease instanceof ZLinkOwnerLeaseFound found
                                            && found.isLiveFor(
                                                    source.ownerId(), source.leaseGeneration());
                            ZLinkJoinDiag.record(
                                    "reply.sourceLeaseCheck",
                                    label
                                            + " srcOwner="
                                            + source.ownerId()
                                            + " srcGen="
                                            + source.leaseGeneration()
                                            + " lease="
                                            + (lease == null
                                                    ? "null"
                                                    : lease.getClass().getSimpleName())
                                            + " live="
                                            + live);
                            return live
                                    ? send.apply(stored)
                                    : CompletableFuture.completedFuture(State.SOURCE_LEASE_EXPIRED);
                        })
                .whenComplete(
                        (state, err) ->
                                ZLinkJoinDiag.record(
                                        "reply.deliverSendResult",
                                        label
                                                + " nextState="
                                                + state
                                                + " err="
                                                + ZLinkJoinDiag.describeError(err)))
                .thenCompose(
                        state ->
                                retry(
                                        () ->
                                                locations.updateRelocationReply(
                                                        stored.withState(state), OPEN),
                                        label + " step=store:" + state)
                                        .whenComplete(
                                                (updated, err) ->
                                                        ZLinkJoinDiag.record(
                                                                "reply.storeStateEnd",
                                                                label
                                                                        + " state="
                                                                        + state
                                                                        + " err="
                                                                        + ZLinkJoinDiag
                                                                                .describeError(
                                                                                        err))))
                .thenAccept(ignored -> {});
    }

    private <T> CompletionStage<T> retry(Supplier<CompletionStage<T>> operation, String label) {
        var result = new CompletableFuture<T>();
        attempt(operation, result, label, 1);
        return result;
    }

    private <T> void attempt(
            Supplier<CompletionStage<T>> operation,
            CompletableFuture<T> result,
            String label,
            int attemptNo) {
        CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> operation.get())
                .whenComplete(
                        (value, failure) -> {
                            if (failure == null) {
                                result.complete(value);
                                return;
                            }
                            Throwable cause = failure;
                            while (cause instanceof CompletionException
                                    && cause.getCause() != null) {
                                cause = cause.getCause();
                            }
                            boolean retriable =
                                    cause instanceof ZLinkFrameworkException framework
                                            && (framework.kind()
                                                            == ZLinkFrameworkErrorKind.UNAVAILABLE
                                                    || framework.kind()
                                                            == ZLinkFrameworkErrorKind
                                                                    .DEADLINE_EXCEEDED);
                            if (retriable) {
                                ZLinkFrameworkException framework = (ZLinkFrameworkException) cause;
                                boolean leaseValid = coordinator.isTargetLeaseValid(writer);
                                ZLinkJoinDiag.record(
                                        "reply.retryDecision",
                                        label
                                                + " attempt="
                                                + attemptNo
                                                + " retry="
                                                + leaseValid
                                                + " kind="
                                                + framework.kind()
                                                + " err="
                                                + ZLinkJoinDiag.describeError(framework));
                                resubmit.accept(
                                        () -> {
                                            if (coordinator.isTargetLeaseValid(writer)) {
                                                attempt(operation, result, label, attemptNo + 1);
                                            } else {
                                                ZLinkJoinDiag.record(
                                                        "reply.retryStoppedLeaseInvalid",
                                                        label + " attempt=" + attemptNo);
                                                result.completeExceptionally(framework);
                                            }
                                        });
                            } else {
                                ZLinkJoinDiag.record(
                                        "reply.retryStoppedNonRetriable",
                                        label
                                                + " attempt="
                                                + attemptNo
                                                + " err="
                                                + ZLinkJoinDiag.describeError(cause));
                                result.completeExceptionally(cause);
                            }
                        });
    }
}
