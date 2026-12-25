package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Executes one Actor relocation through the same fenced control channel used by User Spot
 * aggregates.
 */
final class ZLinkStandaloneActorRelocationScheduler {
    CompletionStage<Void> executeRemote(
            ZLinkStandaloneActorRelocationSourceBuilder.PreparedSource source,
            ZLinkRelocationTransitionClient client,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(restoreDeadline, "restoreDeadline");
        Objects.requireNonNull(cancellation, "cancellation");
        if (timeout.isZero() || timeout.isNegative()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "remote Actor relocation timeout must be positive"));
        }

        var request = source.stageRequest();
        return ZLinkRelocationHandOff.relocate(
                client,
                request,
                settlement -> source.relayCapturedIngress(client, timeout, settlement),
                timeout,
                restoreDeadline,
                source.metrics,
                source::abort,
                source::resumeRejected,
                source::releaseUnsettled,
                settlement -> settle(source, request, settlement.outcome()));
    }

    /** Applies the settled authority of the unit (spec 28 §4.4, spec 30 §13). */
    private static CompletionStage<Void> settle(
            ZLinkStandaloneActorRelocationSourceBuilder.PreparedSource source,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkRelocationTransitionClient.Settlement settlement) {
        return switch (settlement) {
            case TARGET_COMMITTED -> {
                yield ZLinkRelocationHandOff.completeSourceCleanup(
                        source.metrics.telemetryHost(),
                        List.of(
                                source::completeSourceQueueCommit,
                                source::cleanupHostLocal,
                                source::discardInitialAfterCommit));
            }
            case SOURCE_PRESERVED ->
                    source.resumePreserved()
                            .whenComplete(
                                    (ignored, failure) ->
                                            source.metrics.complete(
                                                    failure == null ? settlement : null, false))
                            .thenCompose(
                                    ignored ->
                                            CompletableFuture.failedFuture(
                                                    new ZLinkUserSpotRetireRuntime
                                                            .RelocationBlockedException(
                                                            ZLinkFrameworkRelocationReason
                                                                    .RELOCATION_FAILED,
                                                            "Relocation source Preserve fence won: "
                                                                    + request.spotId())));
            case SOURCE_LEASE_EXPIRED ->
                    source.discardAfterSourceLeaseExpiry()
                            .thenCompose(
                                    ignored ->
                                            CompletableFuture.failedFuture(
                                                    new ZLinkUserSpotRetireRuntime
                                                            .RelocationAuthorityErrorException(
                                                            "Relocation source owner lease expired or authority is Missing: "
                                                                    + request.spotId())));
        };
    }
}
