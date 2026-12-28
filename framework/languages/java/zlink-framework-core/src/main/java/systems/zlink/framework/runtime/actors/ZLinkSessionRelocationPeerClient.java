package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;

/** Owns command 42/43 sealing and one-way command 44 submission. */
public final class ZLinkSessionRelocationPeerClient {
    private final ZLinkInternalMeshNode node;

    public ZLinkSessionRelocationPeerClient(ZLinkInternalMeshNode node) {
        this.node = Objects.requireNonNull(node, "node");
    }

    public CompletionStage<Void> sendRoute(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        Objects.requireNonNull(command, "command");
        return node.sendSessionRelocationRoute(command.session().nodeRid(), command);
    }

    public CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> sealRouteUntilAck(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command, Duration deadline) {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(deadline, "deadline");
        if (deadline.isZero() || deadline.isNegative()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "Session relocation seal deadline must be positive"));
        }
        return node.sealSessionRelocation(command.session().nodeRid(), command, deadline);
    }

    /** The queue capture drained the last turn before the initial seal was submitted. */
    public CompletionStage<Void> confirmSubmission(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command,
            Duration deadline,
            long started) {
        var remaining = deadline.minusNanos(System.nanoTime() - started);
        if (remaining.isNegative() || remaining.isZero()) {
            return CompletableFuture.failedFuture(
                    new TimeoutException("Session submission barrier expired"));
        }
        return sealRouteUntilAck(command, remaining).thenAccept(confirmed -> {});
    }
}
