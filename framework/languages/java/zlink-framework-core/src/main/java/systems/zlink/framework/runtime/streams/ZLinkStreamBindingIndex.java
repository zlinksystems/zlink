package systems.zlink.framework.runtime.streams;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

/** Current outbound binding and relocation-seal owner, confined to the STREAM state lane. */
public final class ZLinkStreamBindingIndex {
    private final ZLinkStateLane lane;
    private final Map<String, Binding> byActor = new HashMap<>();

    public ZLinkStreamBindingIndex(ZLinkStateLane lane) {
        this.lane = lane;
    }

    ZLinkStateLane stateLane() {
        return lane;
    }

    public SessionRoutes forSession(
            ZLinkSessionActorsRuntime owner,
            BooleanSupplier admissionOpen,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid) {
        return new SessionRoutes(owner, admissionOpen, stream, sessionRid);
    }

    ZLinkSessionActorsRuntime currentOwner(String actorId) {
        Binding current = byActor.get(actorId);
        return current == null || current.actorSlot() == 0 ? null : current.session().owner;
    }

    public final class SessionRoutes {
        private final ZLinkSessionActorsRuntime owner;
        private final BooleanSupplier admissionOpen;
        private final ZLinkBackendStreamSocket stream;
        private final RoutingId sessionRid;
        private final Set<String> actorIds = new HashSet<>();

        private SessionRoutes(
                ZLinkSessionActorsRuntime owner,
                BooleanSupplier admissionOpen,
                ZLinkBackendStreamSocket stream,
                RoutingId sessionRid) {
            this.owner = owner;
            this.admissionOpen = admissionOpen;
            this.stream = stream;
            this.sessionRid = sessionRid;
        }

        public CompletionStage<Void> publish(
                String actorId,
                long objectGeneration,
                long bindingGeneration,
                int actorSlot,
                int udpGeneration) {
            return update(
                    () -> {
                        if (!admissionOpen.getAsBoolean()) return;
                        Binding current = byActor.get(actorId);
                        // §8.3 step 2: the node-wide generation orders publications across
                        // Sessions.
                        if (current == null || bindingGeneration > current.bindingGeneration()) {
                            if (current != null) current.session().actorIds.remove(actorId);
                            actorIds.add(actorId);
                            byActor.put(
                                    actorId,
                                    new Binding(
                                            this,
                                            objectGeneration,
                                            bindingGeneration,
                                            actorSlot,
                                            udpGeneration));
                        } else if (bindingGeneration == current.bindingGeneration()
                                && current.session() != this) {
                            // Generations are node-wide unique. An ambiguous route has no slot.
                            byActor.put(
                                    actorId,
                                    new Binding(
                                            current.session(),
                                            objectGeneration,
                                            bindingGeneration,
                                            0,
                                            0));
                        }
                    });
        }

        public CompletionStage<Void> retire(String actorId, long bindingGeneration) {
            return update(
                    () -> {
                        Binding current = byActor.get(actorId);
                        if (current != null
                                && current.session() == this
                                && current.bindingGeneration() == bindingGeneration) {
                            byActor.remove(actorId);
                            actorIds.remove(actorId);
                        }
                    });
        }

        public CompletionStage<Void> retireAll() {
            return update(
                    () -> {
                        actorIds.forEach(byActor::remove);
                        actorIds.clear();
                    });
        }
    }

    public CompletionStage<Boolean> submit(
            ZLinkServiceM6BWireCodec.BoundSessionSend command,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        return lane.runNowOrQueue(() -> submitOnLane(command, payload, null, null, false))
                .thenCompose(terminal -> terminal);
    }

    CompletionStage<Boolean> submitOnLane(
            ZLinkServiceM6BWireCodec.BoundSessionSend command,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            ZLinkMessageFlowTracer flow,
            RoutingId sourceNodeRid,
            boolean remoteIngress) {
        var actor = command.actor().actor();
        Binding current = byActor.get(actor.actorId());
        // §5 and §8.1: relocation preserves this binding identity and seals ingress only.
        if (current == null
                || current.actorSlot() == 0
                || current.objectGeneration() != actor.generation()
                || current.bindingGeneration() != command.expectedBindingGeneration()) {
            if (flow != null) {
                flow.traceBoundSessionPushDrop(sourceNodeRid, actor.actorId(), null, null);
            }
            return CompletableFuture.completedFuture(false);
        }
        if (command.channel() >= 0 && current.session().owner.awaitingAuthenticatedBind()) {
            ZLinkRuntimeMetrics.recordUnreliableStreamDrop("stale_binding");
            return CompletableFuture.completedFuture(true);
        }
        return submitPhysical(current, command.channel(), payload)
                .handle(
                        (ignored, failure) -> {
                            if (failure == null) return true;
                            Throwable cause =
                                    failure instanceof CompletionException
                                            ? failure.getCause()
                                            : failure;
                            if (!(cause instanceof ZlinkSubmitException submit)) {
                                throw new CompletionException(cause);
                            }
                            // §5: local unreliable capability refusal reaches the caller
                            // as InvalidOperation without a drop trace.
                            if (flow != null
                                    && (remoteIngress
                                            || command.channel() < 0
                                            || submit.getResult() != SubmitResult.NOT_SUPPORTED)) {
                                flow.traceBoundSessionPushDrop(
                                        sourceNodeRid,
                                        actor.actorId(),
                                        current.session().sessionRid,
                                        cause);
                            }
                            if (submit.getResult() == SubmitResult.NOT_CONNECTED) {
                                return false;
                            }
                            throw new CompletionException(submit);
                        });
    }

    // Physical admission, completion and disconnect cancellation belong to the backend.
    private CompletionStage<Void> submitPhysical(
            Binding binding, int channel, ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        List<Message> parts = List.of();
        try {
            parts = ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(payload);
            return binding.session()
                    .stream
                    .sendBoundSessionPushAsync(
                            binding.session().sessionRid,
                            binding.actorSlot(),
                            parts,
                            channel,
                            binding.udpGeneration());
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        } finally {
            parts.forEach(Message::close);
        }
    }

    private CompletionStage<Void> update(Runnable work) {
        if (lane.isOnLane()) {
            work.run();
            return CompletableFuture.completedFuture(null);
        }
        // A Session mutation queues its publication without entering or waiting on STREAM.
        return lane.runAsync(work);
    }

    private record Binding(
            SessionRoutes session,
            long objectGeneration,
            long bindingGeneration,
            int actorSlot,
            int udpGeneration) {}
}
