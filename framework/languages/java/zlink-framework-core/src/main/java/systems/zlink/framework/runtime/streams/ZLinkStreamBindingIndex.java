package systems.zlink.framework.runtime.streams;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Current outbound binding and relocation-seal owner, confined to the STREAM state lane. */
public final class ZLinkStreamBindingIndex {
    private final Map<String, Map<Long, Attempt>> pending = new HashMap<>();
    private final Map<ZLinkSessionActorsRuntime, Map<String, Identity>> superseded =
            new HashMap<>();
    private final ZLinkStateLane lane;
    private final Map<String, Binding> byActor = new HashMap<>();

    public ZLinkStreamBindingIndex(ZLinkStateLane lane) {
        this.lane = lane;
    }

    boolean retirePending(
            ZLinkSessionActorsRuntime owner, ZLinkBackendActorRef actor, long bindingGeneration) {
        var bucket = pending.get(actor.actorId());
        var attempt = bucket == null ? null : bucket.get(bindingGeneration);
        var identity =
                new Identity(
                        actor.actorId(), actor.generation(), bindingGeneration, actor.nodeRid());
        if (attempt != null
                && attempt.session.owner == owner
                && identity.equals(attempt.identity)) {
            attempt.discard();
            return true;
        }
        var previous = superseded.get(owner);
        if (previous == null || !previous.remove(actor.actorId(), identity)) return false;
        if (previous.isEmpty()) superseded.remove(owner);
        return true;
    }

    boolean hasNewerBinding(ZLinkSessionActorsRuntime owner, String actorId, long generation) {
        Binding current = byActor.get(actorId);
        return current != null
                && current.session().owner == owner
                && current.bindingGeneration() > generation;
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

    CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> deferSeal(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command,
            Supplier<CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>> decide) {
        var actor = command.actor().actor();
        var session = command.session();
        var route = resolve(actor.actorId(), actor.generation(), session.bindingGeneration(), null);
        if (!(route instanceof Attempt attempt)
                || !attempt.session.sessionRid.equals(session.sessionRid())
                || !attempt.identity.nodeRid().equals(actor.nodeRid())) {
            return decide.get();
        }
        var installed = new CompletableFuture<ZLinkServiceM6BWireCodec.SessionRelocationSealed>();
        attempt.records.addLast(new Deferred<>(binding -> decide.get(), installed, command));
        return installed;
    }

    boolean withdrawSeal(ZLinkServiceM6BWireCodec.SessionRelocationRoute abort) {
        if (abort.action() != ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT) {
            return false;
        }
        var route =
                resolve(
                        abort.actor().actorId(),
                        abort.actor().generation(),
                        abort.session().bindingGeneration(),
                        null);
        if (!(route instanceof Attempt attempt)) return false;
        boolean removed = false;
        for (var item : List.copyOf(attempt.records)) {
            var command = item.seal();
            if (command != null
                    && command.relocation().equals(abort.relocation())
                    && command.coordinator().equals(abort.coordinator())
                    && command.session().equals(abort.session())
                    && command.actor().authorityOwnerGeneration()
                            == abort.currentAuthorityOwnerGeneration()) {
                attempt.records.remove(item);
                item.result().complete(null);
                removed = true;
            }
        }
        return removed;
    }

    private sealed interface Destination permits Binding, Attempt {}

    private record Identity(
            String actorId, long objectGeneration, long bindingGeneration, RoutingId nodeRid) {}

    private static ZLinkFrameworkException unavailable() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                "The requested session binding is no longer current");
    }

    /** Session-Actor binding §5. All admissions and submissions run on the STREAM lane. */
    public final class Attempt implements Destination {
        private final SessionRoutes session;
        private final ArrayDeque<Deferred<?>> records = new ArrayDeque<>();
        private final CompletableFuture<Void> failure = new CompletableFuture<>();
        private Identity identity;

        private Attempt(SessionRoutes session) {
            this.session = session;
        }

        public CompletionStage<Void> prepare(ZLinkBackendActorRef actor, long generation) {
            return update(
                    () -> {
                        requireActive();
                        if (session.retired
                                || session.admissionClosed
                                || !session.admissionOpen.getAsBoolean()) {
                            throw unavailable();
                        }
                        if (generation <= 0) {
                            // Only retirement can address an installation without a generation.
                            session.prepared.add(this);
                            return;
                        }
                        identity =
                                new Identity(
                                        actor.actorId(),
                                        actor.generation(),
                                        generation,
                                        actor.nodeRid());
                        Binding current = byActor.get(actor.actorId());
                        if (current != null && current.bindingGeneration() > generation) {
                            throw unavailable();
                        }
                        var bucket =
                                pending.computeIfAbsent(actor.actorId(), key -> new HashMap<>());
                        if (bucket.putIfAbsent(generation, this) != null) {
                            throw unavailable();
                        }
                        session.prepared.add(this);
                    });
        }

        private boolean detach() {
            if (!session.prepared.remove(this)) return false;
            if (identity == null) return true;
            var bucket = pending.get(identity.actorId());
            bucket.remove(identity.bindingGeneration());
            if (bucket.isEmpty()) pending.remove(identity.actorId());
            return true;
        }

        private void discard() {
            if (detach()) {
                failure.completeExceptionally(unavailable());
                drain(null);
            }
        }

        public void verifyGeneration(long generation) {
            if (identity != null && identity.bindingGeneration() != generation) throw unavailable();
        }

        public void requireActive() {
            if (failure.isDone() || session.retired || session.admissionClosed) throw unavailable();
        }

        public <T> CompletionStage<T> track(CompletionStage<T> installation) {
            var result = installation.toCompletableFuture().copy();
            interruptOnDiscard(result);
            return result;
        }

        public <T> CompletionStage<T> track(CompletionStage<T> installation, Consumer<T> rollback) {
            var result = new CompletableFuture<T>();
            interruptOnDiscard(result);
            installation.whenComplete(
                    (value, cause) -> {
                        if (cause != null) {
                            result.completeExceptionally(cause);
                        } else if (!result.complete(value)) {
                            rollback.accept(value);
                        }
                    });
            return result;
        }

        private void interruptOnDiscard(CompletableFuture<?> result) {
            ZLinkStateLane.publishOutsideLane(
                    failure, (ignored, cause) -> result.completeExceptionally(cause));
            observe(result);
        }

        public void observe(CompletionStage<?> stage) {
            var result = stage.toCompletableFuture();
            result.whenComplete(
                    (value, cause) -> {
                        if (cause != null) {
                            // A failed admission must pass through rollback before bind completes.
                            if (result.isCancelled()) failure.completeExceptionally(cause);
                            update(
                                    () -> {
                                        if (detach()) drain(null);
                                    });
                        }
                    });
        }

        private void drain(Binding binding) {
            while (!records.isEmpty()) records.removeFirst().deliver(binding);
        }

        private <T> CompletionStage<T> enqueue(Function<Binding, CompletionStage<T>> operation) {
            var result = new CompletableFuture<T>();
            records.addLast(new Deferred<>(operation, result, null));
            return result;
        }

        public CompletionStage<Void> publish(
                String actorId,
                long objectGeneration,
                long bindingGeneration,
                int actorSlot,
                int udpGeneration) {
            return update(
                    () -> {
                        requireActive();
                        verifyGeneration(bindingGeneration);
                        if (identity != null
                                && (!identity.actorId().equals(actorId)
                                        || identity.objectGeneration() != objectGeneration
                                        || !session.prepared.contains(this))) {
                            throw unavailable();
                        }
                        session.publishOnLane(
                                actorId,
                                objectGeneration,
                                bindingGeneration,
                                actorSlot,
                                udpGeneration);
                        if (detach()) {
                            Binding winner = byActor.get(actorId);
                            if (winner.session() != session
                                    || winner.bindingGeneration() != bindingGeneration
                                    || winner.actorSlot() == 0) {
                                drain(null);
                                throw unavailable();
                            }
                            drain(winner);
                        }
                    });
        }
    }

    public final class SessionRoutes {
        private final ZLinkSessionActorsRuntime owner;
        private final BooleanSupplier admissionOpen;
        private final ZLinkBackendStreamSocket stream;
        private final RoutingId sessionRid;
        private volatile boolean retired;
        private volatile boolean admissionClosed;
        private final Set<Attempt> prepared = new HashSet<>();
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

        public Attempt attempt() {
            return new Attempt(this);
        }

        public CompletionStage<Void> publish(
                String actorId,
                long objectGeneration,
                long bindingGeneration,
                int actorSlot,
                int udpGeneration) {
            return update(
                    () ->
                            publishOnLane(
                                    actorId,
                                    objectGeneration,
                                    bindingGeneration,
                                    actorSlot,
                                    udpGeneration));
        }

        private void publishOnLane(
                String actorId,
                long objectGeneration,
                long bindingGeneration,
                int actorSlot,
                int udpGeneration) {
            if (retired || admissionClosed || !admissionOpen.getAsBoolean()) throw unavailable();
            Binding current = byActor.get(actorId);
            // §8.3 step 2: the node-wide generation orders publications across
            // Sessions.
            if (current == null || bindingGeneration > current.bindingGeneration()) {
                if (current != null) current.session().actorIds.remove(actorId);
                var previous = superseded.get(owner);
                if (previous != null) {
                    previous.remove(actorId);
                    if (previous.isEmpty()) superseded.remove(owner);
                }
                actorIds.add(actorId);
                byActor.put(
                        actorId,
                        new Binding(
                                this,
                                objectGeneration,
                                bindingGeneration,
                                actorSlot,
                                udpGeneration));
                var bucket = pending.get(actorId);
                if (bucket != null) {
                    for (var attempt : List.copyOf(bucket.values())) {
                        if (attempt.identity.bindingGeneration() < bindingGeneration) {
                            // Command 51 can arrive after the winning Session publishes.
                            if (attempt.session != this) {
                                superseded
                                        .computeIfAbsent(
                                                attempt.session.owner, key -> new HashMap<>())
                                        .put(actorId, attempt.identity);
                            }
                            attempt.discard();
                        }
                    }
                }
            } else if (bindingGeneration == current.bindingGeneration()
                    && current.session() != this) {
                // Generations are node-wide unique. An ambiguous route has no slot.
                byActor.put(
                        actorId,
                        new Binding(current.session(), objectGeneration, bindingGeneration, 0, 0));
            }
        }

        public CompletionStage<Void> close(
                ZLinkServiceM6BWireCodec.BoundSessionClose request,
                BooleanSupplier matchesPhysicalSession,
                BooleanSupplier requestPending,
                Supplier<CompletionStage<Void>> close) {
            return lane.<CompletionStage<Void>>runNowOrQueue(
                            () -> {
                                if (!sessionRid.equals(request.session().sessionRid())
                                        || !matchesPhysicalSession.getAsBoolean()
                                        || !requestPending.getAsBoolean()) {
                                    throw unavailable();
                                }
                                // §5: the physical callback owns the final close until removal.
                                if (retired) return close.get();
                                var route =
                                        resolve(
                                                request.actorId(),
                                                request.objectGeneration(),
                                                request.session().retiredBindingGeneration(),
                                                this);
                                if (route instanceof Binding) return close.get();
                                if (!(route instanceof Attempt attempt)) throw unavailable();
                                return attempt.enqueue(
                                        binding -> {
                                            if (binding == null
                                                    || !matchesPhysicalSession.getAsBoolean()
                                                    || !requestPending.getAsBoolean()) {
                                                return CompletableFuture.failedFuture(
                                                        unavailable());
                                            }
                                            return close.get();
                                        });
                            })
                    .thenCompose(terminal -> terminal);
        }

        public CompletionStage<Void> unbind(
                ZLinkServiceM6BWireCodec.BoundSessionUnbound request,
                BooleanSupplier matchesPhysicalSession,
                Supplier<CompletionStage<Void>> unbind) {
            return lane.<CompletionStage<Boolean>>runNowOrQueue(
                            () -> {
                                if (!sessionRid.equals(request.session().sessionRid())
                                        || !matchesPhysicalSession.getAsBoolean()
                                        || retired) {
                                    return CompletableFuture.completedFuture(false);
                                }
                                var route =
                                        resolve(
                                                request.actorId(),
                                                request.objectGeneration(),
                                                request.session().retiredBindingGeneration(),
                                                this);
                                if (route instanceof Binding) {
                                    return CompletableFuture.completedFuture(true);
                                }
                                if (!(route instanceof Attempt attempt)) {
                                    return CompletableFuture.completedFuture(false);
                                }
                                return attempt.enqueue(
                                        binding ->
                                                CompletableFuture.completedFuture(
                                                        binding != null
                                                                && matchesPhysicalSession
                                                                        .getAsBoolean()));
                            })
                    .thenCompose(ready -> ready)
                    .thenCompose(
                            shouldUnbind ->
                                    shouldUnbind
                                            ? unbind.get()
                                            : CompletableFuture.completedFuture(null));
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

        public boolean retired() {
            return retired;
        }

        public boolean admissionClosed() {
            return admissionClosed;
        }

        public CompletionStage<Boolean> isSupersededByAnotherSession(
                String actorId, long bindingGeneration) {
            return lane.runNowOrQueue(
                    () -> {
                        Binding current = byActor.get(actorId);
                        return current != null
                                && current.session() != this
                                && current.bindingGeneration() > bindingGeneration;
                    });
        }

        /**
         * §8.1: stops admitting new binds, pushes, and replies for this Session on seal timeout
         * while retaining its entries in {@code byActor} so another Session replaces them normally
         * and physical close completes cleanup.
         */
        public CompletionStage<Void> closeAdmission() {
            admissionClosed = true;
            return update(
                    () -> {
                        admissionClosed = true;
                        for (var attempt : List.copyOf(prepared)) attempt.discard();
                    });
        }

        public CompletionStage<Void> retireAll() {
            retired = true;
            return update(
                    () -> {
                        retired = true;
                        for (var attempt : List.copyOf(prepared)) attempt.discard();
                        for (String actorId : actorIds) {
                            Binding current = byActor.get(actorId);
                            if (current != null && current.session() == this) {
                                byActor.remove(actorId);
                            }
                        }
                        actorIds.clear();
                        superseded.remove(owner);
                    });
        }
    }

    private record Deferred<T>(
            Function<Binding, CompletionStage<T>> operation,
            CompletableFuture<T> result,
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal) {
        void deliver(Binding binding) {
            if (result.isDone()) return;
            try {
                ZLinkStateLane.publishOutsideLane(
                        operation.apply(binding).toCompletableFuture(),
                        (value, failure) -> {
                            if (failure == null) result.complete(value);
                            else result.completeExceptionally(failure);
                        });
            } catch (RuntimeException failure) {
                result.completeExceptionally(failure);
            }
        }
    }

    // §5 and §8.1: relocation preserves binding identity and seals ingress only.
    private Destination resolve(
            String actorId, long objectGeneration, long bindingGeneration, SessionRoutes session) {
        Binding current = byActor.get(actorId);
        if (current != null
                && !current.session().retired
                && !current.session().admissionClosed
                && current.actorSlot() != 0
                && current.objectGeneration() == objectGeneration
                && current.bindingGeneration() == bindingGeneration
                && (session == null || current.session() == session)) {
            return current;
        }
        var bucket = pending.get(actorId);
        if (bucket == null) return null;
        Attempt attempt = bucket.get(bindingGeneration);
        return attempt != null
                        && !attempt.session.retired
                        && !attempt.session.admissionClosed
                        && attempt.identity.objectGeneration() == objectGeneration
                        && (session == null || attempt.session == session)
                ? attempt
                : null;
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
        var route =
                resolve(
                        actor.actorId(),
                        actor.generation(),
                        command.expectedBindingGeneration(),
                        null);
        if (route instanceof Attempt attempt) {
            // The receive owner retains the payload until the returned stage settles.
            return attempt.enqueue(
                    binding -> send(binding, command, payload, flow, sourceNodeRid, remoteIngress));
        }
        return send((Binding) route, command, payload, flow, sourceNodeRid, remoteIngress);
    }

    private CompletionStage<Boolean> send(
            Binding current,
            ZLinkServiceM6BWireCodec.BoundSessionSend command,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            ZLinkMessageFlowTracer flow,
            RoutingId sourceNodeRid,
            boolean remoteIngress) {
        var actor = command.actor().actor();
        if (current == null) {
            if (flow != null) {
                flow.traceBoundSessionPushDrop(sourceNodeRid, actor.actorId(), null, null);
            }
            return CompletableFuture.completedFuture(false);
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
            int udpGeneration)
            implements Destination {}
}
