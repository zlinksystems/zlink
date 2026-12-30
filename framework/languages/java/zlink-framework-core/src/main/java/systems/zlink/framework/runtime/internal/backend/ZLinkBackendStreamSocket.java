package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamRoute;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

public interface ZLinkBackendStreamSocket extends ZLinkBackendSocket, ZLinkBackendReceiveSocket {
    /** Returns the actual endpoint selected by the most recent bind. */
    default String lastEndpoint() {
        return "";
    }

    void setTlsServer(String certificatePath, String keyPath, boolean requireClientCertificate);

    Duration DEFAULT_LINGER = Duration.ofSeconds(1);

    void setLinger(Duration linger);

    void setMaxMessageSize(long value);

    default void configureUdp(
            byte[] key, byte[] previousKey, long protocolId, String publicAddress) {
        throw new UnsupportedOperationException("Backend does not support UDP STREAM");
    }

    /**
     * Completes after Core accepted the unreliable submit on this connection's route. A backend
     * without an unreliable path fails the send; there is no reliable fallback.
     */
    default CompletionStage<Void> sendUnreliableAsync(
            RoutingId rid,
            ZLinkStreamHeader header,
            List<Message> parts,
            int channel,
            int bindingGeneration) {
        return CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_SUPPORTED));
    }

    default boolean disconnectPending(RoutingId rid) {
        return false;
    }

    default CompletionStage<Void> drainMonitor(
            RoutingId rid, java.util.function.BooleanSupplier waiting) {
        return CompletableFuture.completedFuture(null);
    }

    /** The connection's unreliable route once Core reported it; empty before that. */
    default Optional<ZLinkStreamRoute> route(RoutingId rid) {
        return Optional.empty();
    }

    /**
     * Completes when Core's ConnectionReady for this connection has set its route, so the Session
     * of a connection never runs user code before the route is known. Fails when the transport is
     * unknown or the peer has disconnected. Returns false when Session closure releases the wait. A
     * backend without route negotiation returns true immediately.
     */
    default CompletionStage<Boolean> routeReady(
            RoutingId rid, CompletionStage<Void> sessionClosing) {
        return CompletableFuture.completedFuture(true);
    }

    /** Waits for a complete record or an explicit notification to the reader. */
    default boolean waitForReceive() {
        return waitForReadable(Duration.ofMillis(250));
    }

    /** Notifies an idle reader so it can finish the current receive round. */
    default void wakeReceive() {}

    /** Receives one raw STREAM record, or {@code null} when no record is ready. */
    ZLinkBackendStreamReceived recv();

    default void disconnectPeer(RoutingId routingId) {
        // Alternate test backends may not own a native STREAM transport.
    }

    /** Requests a physical peer close for a specific bound Actor slot. */
    default CompletionStage<Void> disconnectBoundSessionPeerAsync(
            RoutingId routingId, int actorSlot) {
        try {
            disconnectPeer(routingId);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** Requests a bound-peer close if the command is still pending when it reaches its lane. */
    default CompletionStage<Void> disconnectBoundSessionPeerAsync(
            RoutingId routingId, int actorSlot, BooleanSupplier requestPending) {
        if (!requestPending.getAsBoolean()) return CompletableFuture.completedFuture(null);
        return disconnectBoundSessionPeerAsync(routingId, actorSlot);
    }

    /**
     * Allocates the next ingress sequence owned by this physical Session. A zero result means that
     * an alternate backend leaves allocation to the Framework Session ingress gate.
     */
    default long allocateBoundSessionIngressSequence() {
        return 0;
    }

    /** Returns the exact generation of the current bound-Actor route, or zero when absent. */
    default long boundActorBindingGeneration(RoutingId sessionRid, String actorId) {
        return 0;
    }

    /** Publishes a prepared native route after the Actor-bound control has been submitted. */
    default void publishBoundActor(RoutingId sessionRid, String actorId) {}

    void onTransportError(ZLinkBackendStreamErrorHandler handler);

    void startSessionService();

    boolean send(RoutingId routingId, List<Message> parts, SendFlags flags);

    /** Delivers an Actor-to-Session frame without adding another STREAM header. */
    default boolean sendBoundSessionPush(
            RoutingId routingId, List<Message> parts, SendFlags flags) {
        return send(routingId, parts, flags);
    }

    default boolean sendBoundSessionPush(
            RoutingId routingId, int actorSlot, List<Message> parts, SendFlags flags) {
        return sendBoundSessionPush(routingId, parts, flags);
    }

    /**
     * Completes when one already-framed Actor-to-Session record is physically accepted. Native
     * backends own any backpressure wait.
     */
    default CompletionStage<Void> sendBoundSessionPushAsync(
            RoutingId routingId, List<Message> parts) {
        try {
            return sendBoundSessionPush(routingId, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    default CompletionStage<Void> sendBoundSessionPushAsync(
            RoutingId routingId, int actorSlot, List<Message> parts) {
        return sendBoundSessionPushAsync(routingId, parts);
    }

    default CompletionStage<Void> sendBoundSessionPushAsync(
            RoutingId routingId,
            int actorSlot,
            List<Message> parts,
            int channel,
            int udpGeneration) {
        if (channel >= 0) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_SUPPORTED));
        }
        return sendBoundSessionPushAsync(routingId, actorSlot, parts);
    }

    boolean send(RoutingId routingId, String packetName, List<Message> parts, SendFlags flags);

    boolean send(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts, SendFlags flags);

    /**
     * Completes when the backend has accepted one physical STREAM send. Implementations backed by a
     * native binding own any admission wait.
     */
    default CompletionStage<Void> sendAsync(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
        try {
            return send(routingId, header, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    default CompletionStage<Void> admitActorBound(
            RoutingId rid,
            ZLinkStreamHeader bound,
            Message boundPayload,
            ZLinkStreamHeader generation,
            Message generationPayload) {
        return sendAsync(rid, bound, List.of(boundPayload))
                .thenCompose(ignored -> sendAsync(rid, generation, List.of(generationPayload)));
    }

    boolean reply(
            RoutingId routingId,
            long requestSeq,
            String packetName,
            List<Message> parts,
            SendFlags flags);

    boolean reply(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts, SendFlags flags);

    /**
     * Completes when the backend has accepted one physical STREAM reply. Implementations backed by
     * a native binding own any admission wait.
     */
    default CompletionStage<Void> replyAsync(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
        try {
            return reply(routingId, header, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    ZLinkBackendActorBindOperation bindActor(RoutingId sessionRid, ZLinkBackendActorRef actor);

    ZLinkBackendActorBindOperation bindActor(
            RoutingId sessionRid, ZLinkBackendActorRef actor, int actorSlot, int udpGeneration);

    default ZLinkBackendActorBindOperation bindActor(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            int actorSlot,
            int udpGeneration,
            ZLinkInternalSpotNode actorSpotNode) {
        return bindActor(sessionRid, actor, actorSlot, udpGeneration);
    }

    /** Releases only the Session owner's slot. The Actor turn owns its own binding. */
    CompletionStage<Void> releaseDisconnectedActor(
            RoutingId sessionRid, String actorId, long generation, Duration timeout);

    ZLinkBackendActorUnbindOperation unbindActor(RoutingId sessionRid, String actorId);

    default ZLinkBackendActorUnbindOperation unbindActor(
            RoutingId sessionRid, String actorId, long expectedBindingGeneration) {
        return new ZLinkBackendActorUnbindOperation() {
            @Override
            public CompletionStage<Void> submit(Duration timeout) {
                return submit(timeout, null);
            }

            @Override
            public CompletionStage<Void> submit(
                    Duration timeout,
                    java.util.concurrent.CompletableFuture<Void> requestAdmission) {
                if (boundActorBindingGeneration(sessionRid, actorId) != expectedBindingGeneration) {
                    if (requestAdmission != null) requestAdmission.complete(null);
                    return java.util.concurrent.CompletableFuture.completedFuture(null);
                }
                return unbindActor(sessionRid, actorId).submit(timeout, requestAdmission);
            }
        };
    }

    boolean sendBoundActor(
            RoutingId sessionRid, String actorId, List<Message> parts, SendFlags flags);

    boolean relayBoundActor(
            RoutingId sessionRid,
            String actorId,
            ZLinkStreamHeader header,
            List<Message> parts,
            SendFlags flags);

    /**
     * Completes when the backend has accepted one physical bound-Actor relay. Logical route lookup
     * and protocol retransmission remain caller-owned.
     */
    default CompletionStage<Void> relayBoundActorAsync(
            RoutingId sessionRid, String actorId, ZLinkStreamHeader header, List<Message> parts) {
        try {
            return relayBoundActor(sessionRid, actorId, header, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    /** Relays one admitted ingress record without reallocating its sequence. */
    default CompletionStage<Void> relayBoundActorAsync(
            RoutingId sessionRid,
            String actorId,
            long sourceSessionSequence,
            ZLinkStreamHeader header,
            List<Message> parts) {
        try {
            return relayBoundActor(
                            sessionRid,
                            actorId,
                            sourceSessionSequence,
                            header,
                            parts,
                            SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    /** Relays ingress with the sequence already accepted by the owner gate. */
    default boolean relayBoundActor(
            RoutingId sessionRid,
            String actorId,
            long sourceSessionSequence,
            ZLinkStreamHeader header,
            List<Message> parts,
            SendFlags flags) {
        return relayBoundActor(sessionRid, actorId, header, parts, flags);
    }

    /**
     * Changes the physical Actor route without creating a new logical Session binding generation.
     */
    default CompletionStage<Void> relocateBoundActor(
            RoutingId sessionRid,
            String actorId,
            long bindingGeneration,
            ZLinkBackendActorRef targetActor,
            ZLinkInternalSpotNode targetSpotNode,
            Duration timeout) {
        return unbindActor(sessionRid, actorId)
                .submit(timeout)
                .thenCompose(ignored -> bindActor(sessionRid, targetActor).submit(timeout));
    }

    /**
     * Completes after an internal bound-Actor request has been handled by the target Framework
     * runtime. This is not an application-facing API.
     */
    default CompletionStage<List<Message>> requestBoundActor(
            RoutingId sessionRid,
            String actorId,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("bound Actor request is unavailable"));
    }

    /** Requests through the ingress sequence already accepted by the owner. */
    default CompletionStage<List<Message>> requestBoundActor(
            RoutingId sessionRid,
            String actorId,
            long sourceSessionSequence,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout) {
        return requestBoundActor(sessionRid, actorId, header, parts, timeout);
    }

    /** Sends an internal request to the supplied exact Actor identity. */
    default CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("exact Actor request is unavailable"));
    }

    /**
     * Sends an internal request to the supplied exact Actor identity, completing {@code
     * requestAdmission} when the transport accepts the request.
     */
    default CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        CompletionStage<List<Message>> reply = requestExactActor(actor, header, parts, timeout);
        if (requestAdmission != null) {
            reply.whenComplete(
                    (ignored, failure) -> {
                        if (failure == null) {
                            requestAdmission.complete(null);
                        } else {
                            requestAdmission.completeExceptionally(failure);
                        }
                    });
        }
        return reply;
    }

    /** Sends an internal request through the SpotNode that owns the Actor's Mesh. */
    default CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout,
            ZLinkInternalSpotNode actorSpotNode,
            CompletableFuture<Void> requestAdmission) {
        return requestExactActor(actor, header, parts, timeout, requestAdmission);
    }
}
