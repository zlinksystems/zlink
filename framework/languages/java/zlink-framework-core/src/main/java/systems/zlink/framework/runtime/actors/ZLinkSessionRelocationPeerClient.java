package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Owns command 42/43 sealing and one-way command 44 submission. */
public final class ZLinkSessionRelocationPeerClient {
    private final ZLinkInternalMeshNode node;
    private final ZLinkServiceM6BWireCodec codec;

    public ZLinkSessionRelocationPeerClient(ZLinkInternalMeshNode node) {
        this(node, new ZLinkServiceM6BWireCodec());
    }

    ZLinkSessionRelocationPeerClient(ZLinkInternalMeshNode node, ZLinkServiceM6BWireCodec codec) {
        this.node = Objects.requireNonNull(node, "node");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    public CompletionStage<Void> sendRoute(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        Objects.requireNonNull(command, "command");
        return node.sendSessionRelocationRoute(
                command.session().nodeRid(), codec.encodeSessionRelocationRoute(command));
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
        return node.requestSessionRelocationSeal(
                        command.session().nodeRid(),
                        codec.encodeSessionRelocationSeal(command),
                        deadline)
                .thenApply(codec::decodeSessionRelocationSealed)
                .thenApply(
                        sealedAck -> {
                            if (!sealedAck.echoes(command)) {
                                throw new ZLinkConfigurationException(
                                        "command 43 differs from command 42");
                            }
                            return sealedAck;
                        });
    }
}
