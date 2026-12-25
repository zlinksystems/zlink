package systems.zlink.framework.runtime.binding;

import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.InstanceSpotActivationHandler;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Framework-owned Instance Spot activation barrier. Only an Instance-marked direct operation calls
 * this registry; ordinary missing Spot routes do not.
 */
final class ZLinkJavaInstanceSpotRegistry {
    private final ZLinkStateLane ingressLane;
    private final Executor applicationExecutor;
    private final String meshName;

    record Registration(
            BiFunction<String, Long, ZLinkBackendSpot> factory,
            InstanceSpotActivationHandler hook,
            systems.zlink.framework.runtime.internal.metrics.ZLinkInstanceSpotMetrics metrics) {}

    final Map<String, Registration> factories = new ConcurrentHashMap<>();
    private final Map<String, String> stableTypes = new ConcurrentHashMap<>();
    private final Map<String, ActivationOperation> activations = new ConcurrentHashMap<>();

    ZLinkJavaInstanceSpotRegistry(ZLinkStateLane ingressLane, Executor applicationExecutor) {
        this(ingressLane, applicationExecutor, null);
    }

    ZLinkJavaInstanceSpotRegistry(
            ZLinkStateLane ingressLane, Executor applicationExecutor, String meshName) {
        this.meshName = meshName;
        this.ingressLane = Objects.requireNonNull(ingressLane, "ingressLane");
        this.applicationExecutor =
                Objects.requireNonNull(applicationExecutor, "applicationExecutor");
    }

    void register(String stableType, BiFunction<String, Long, ZLinkBackendSpot> factory) {
        register(
                stableType,
                factory,
                (type, route, spot) -> CompletableFuture.completedFuture(null));
    }

    void register(
            String stableType,
            BiFunction<String, Long, ZLinkBackendSpot> factory,
            InstanceSpotActivationHandler hook) {
        requireType(stableType);
        factories.compute(
                stableType,
                (type, previous) -> {
                    if (previous != null)
                        throw new IllegalStateException(
                                "Instance Spot type is already registered: " + stableType);
                    return new Registration(
                            Objects.requireNonNull(factory, "factory"),
                            Objects.requireNonNull(hook, "hook"),
                            meshName == null
                                    ? null
                                    : new systems.zlink.framework.runtime.internal.metrics
                                            .ZLinkInstanceSpotMetrics(meshName, stableType));
                });
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        return activate(
                spotId,
                requestedType,
                route,
                Long.MAX_VALUE,
                (ignored, admission) -> {
                    admission.complete(null);
                    return CompletableFuture.completedFuture(null);
                });
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            long deadlineUnixMs,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst) {
        Objects.requireNonNull(spotId, "spotId");
        Objects.requireNonNull(route, "route");
        return activate(
                spotId,
                requestedType,
                deadlineUnixMs,
                () -> CompletableFuture.completedFuture(route),
                enqueueFirst);
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            long deadlineUnixMs,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes) {
        return activate(
                spotId, requestedType, route, deadlineUnixMs, enqueueFirst, payloadBytes, true);
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            long deadlineUnixMs,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes,
            boolean request) {
        return activate(
                spotId,
                requestedType,
                deadlineUnixMs,
                () -> CompletableFuture.completedFuture(route),
                enqueueFirst,
                payloadBytes,
                request);
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>> authority,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst) {
        return activate(spotId, requestedType, deadlineUnixMs, authority, enqueueFirst, 0L, true);
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>> authority,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes) {
        return activate(
                spotId, requestedType, deadlineUnixMs, authority, enqueueFirst, payloadBytes, true);
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>> authority,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes,
            boolean request) {
        return activate(
                spotId,
                requestedType,
                deadlineUnixMs,
                authority,
                enqueueFirst,
                payloadBytes,
                request,
                null);
    }

    /**
     * Starts the activation or joins it. Messages arrive here on the application lane. The claim is
     * made before this returns, and an operation that finds the Spot Ready submits its message
     * before this returns, so the next task of that lane follows both.
     */
    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>> authority,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes,
            boolean request,
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived received) {
        Objects.requireNonNull(spotId, "spotId");
        String selected = selectType(spotId, requestedType);
        String recorded = stableTypes.putIfAbsent(spotId, selected);
        if (recorded != null && !recorded.equals(selected)) {
            var metrics = factories.get(selected).metrics();
            if (metrics != null) metrics.conflict("spot_type");
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "Instance Spot stable type does not match authority"));
        }
        ActivationOperation candidate = new ActivationOperation();
        var claim =
                ingressLane.awaitResult(
                        () -> {
                            var previous = activations.get(spotId);
                            // The callers of a failed activation can still be settling behind its
                            // tail. A new operation starts over instead of joining them.
                            var current =
                                    previous != null && previous.leader.isCompletedExceptionally()
                                            ? null
                                            : previous;
                            if (current == null) {
                                candidate.first =
                                        received == null
                                                ? null
                                                : received.activationMessage().orElse(null);
                            } else {
                                candidate.leader = current.leader;
                                var first = candidate.leader.first;
                                if (first != null
                                        && received != null
                                        && received.activationMessage()
                                                .filter(first::sameOperation)
                                                .isPresent()) {
                                    return new Claim(previous, current, true);
                                }
                            }
                            activations.put(spotId, candidate);
                            return new Claim(previous, current, false);
                        });
        if (claim.duplicate()) {
            received.close();
            return CompletableFuture.completedFuture(null);
        }
        var previous = claim.previous();
        var current = claim.current();
        if (current == null || !current.isDone()) {
            // The activation retains the message, so its permit goes back
            // (04-application-job-queue-and-backpressure §3).
            var permit = ZLinkApplicationJobContext.transferQueuedOwnership();
            if (permit != null) permit.close();
        }
        CompletionStage<Activation> result =
                activateRegistered(
                        spotId,
                        selected,
                        deadlineUnixMs,
                        authority,
                        enqueueFirst,
                        candidate,
                        current,
                        payloadBytes,
                        request);
        // Host stop waits for these terminals, so a restarted activation still follows the one it
        // replaced.
        CompletableFuture.allOf(
                        previous == null
                                ? CompletableFuture.completedFuture(null)
                                : previous.terminal,
                        result.handle((value, failure) -> null).toCompletableFuture())
                .whenComplete(
                        (value, failure) -> {
                            if (candidate.isCompletedExceptionally())
                                activations.remove(spotId, candidate);
                            candidate.terminal.complete(null);
                        });
        return result;
    }

    private CompletionStage<Activation> activateRegistered(
            String spotId,
            String selected,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>> authority,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            ActivationOperation candidate,
            ActivationOperation current,
            long payloadBytes,
            boolean request) {
        var metrics = factories.get(selected).metrics();
        boolean cold = current == null || !current.isDone();
        long startedNanos = current == null && metrics != null ? System.nanoTime() : 0L;
        CompletionStage<Activation> observed = candidate;
        if (metrics != null && cold) {
            metrics.retain(payloadBytes);
            observed =
                    candidate.whenComplete(
                            (activation, failure) -> {
                                metrics.release(payloadBytes);
                                if (current == null) metrics.terminal(startedNanos, failure);
                            });
        }
        if (current != null) {
            var result = new CompletableFuture<Activation>();
            BiConsumer<Activation, Throwable> join =
                    (value, failure) -> {
                        if (failure != null) {
                            candidate.completeExceptionally(failure);
                            result.completeExceptionally(failure);
                            return;
                        }
                        // This operation's queue admission is submitted first, so joined
                        // operations enter in arrival order (06-spot-address-messaging.ko.md:423).
                        // The registry then records Ready, which also releases the next joined
                        // operation, before this caller observes the join
                        // (09-object-lifecycle.ko.md:134-137). Ready stays even when this
                        // operation's queue admission fails.
                        CompletionStage<Void> admission;
                        try {
                            admission =
                                    Objects.requireNonNull(
                                            enqueueFirst.apply(
                                                    value.spot(), new CompletableFuture<>()),
                                            "Instance Spot admission returned null");
                        } catch (RuntimeException | Error refusal) {
                            admission = CompletableFuture.failedFuture(refusal);
                        }
                        candidate.complete(value);
                        admission.whenComplete(
                                (ignored, terminalFailure) -> {
                                    if (terminalFailure == null) result.complete(value);
                                    else result.completeExceptionally(terminalFailure);
                                });
                    };
            if (current.isDone()) current.whenComplete(join);
            else current.whenCompleteAsync(join, applicationExecutor);
            return result;
        }
        // Settled once, either by submitting the first message to the queue or by a failure that
        // comes before it. A submitted message ends only through its queue terminal.
        var firstSubmission = new CompletableFuture<CompletionStage<Void>>();
        try {
            Supplier<CompletionStage<Activation>> start =
                    () ->
                            authority
                                    .get()
                                    .thenComposeAsync(
                                            route -> {
                                                ZLinkBackendSpot spot =
                                                        factories
                                                                .get(selected)
                                                                .factory()
                                                                .apply(
                                                                        spotId,
                                                                        route.objectGeneration());
                                                if (spot == null) {
                                                    throw new IllegalStateException(
                                                            "Instance Spot factory returned null");
                                                }
                                                if (spot.lifecycleGeneration()
                                                        != route.objectGeneration()) {
                                                    throw new IllegalStateException(
                                                            "Instance Spot factory returned a stale"
                                                                    + " generation");
                                                }
                                                return factories
                                                        .get(selected)
                                                        .hook()
                                                        .activate(
                                                                selected,
                                                                route,
                                                                spot,
                                                                deadlineUnixMs,
                                                                (activated, admission) ->
                                                                        submitFirst(
                                                                                firstSubmission,
                                                                                () ->
                                                                                        enqueueFirst
                                                                                                .apply(
                                                                                                        activated,
                                                                                                        admission)),
                                                                request,
                                                                (register, openQueue) ->
                                                                        admitJoined(
                                                                                spotId,
                                                                                candidate,
                                                                                new Activation(
                                                                                        selected,
                                                                                        spot),
                                                                                register,
                                                                                openQueue,
                                                                                candidate))
                                                        .whenComplete(
                                                                (ignored, failure) -> {
                                                                    if (failure != null)
                                                                        spot.close();
                                                                })
                                                        .thenApply(
                                                                ignored ->
                                                                        new Activation(
                                                                                selected, spot));
                                            },
                                            applicationExecutor);
            factories
                    .get(selected)
                    .hook()
                    .admit(start)
                    .whenComplete(
                            (value, failure) -> {
                                if (failure == null) candidate.complete(value);
                                else failActivation(candidate, firstSubmission, failure);
                            });
        } catch (RuntimeException | Error failure) {
            failActivation(candidate, firstSubmission, failure);
        }
        // A failure settles inside an ingressLane turn, so its callers continue elsewhere.
        return observed.handleAsync(
                        (value, failure) ->
                                failure == null
                                        ? firstSubmission
                                                .thenCompose(terminal -> terminal)
                                                .thenApply(ignored -> value)
                                        : CompletableFuture.<Activation>failedFuture(failure),
                        applicationExecutor)
                .thenCompose(stage -> stage);
    }

    private static CompletionStage<Void> submitFirst(
            CompletableFuture<CompletionStage<Void>> firstSubmission,
            Supplier<CompletionStage<Void>> enqueueFirst) {
        var terminal = new CompletableFuture<Void>();
        if (!firstSubmission.complete(terminal))
            throw new IllegalStateException("Instance Spot activation has already ended");
        try {
            Objects.requireNonNull(enqueueFirst.get(), "first message terminal")
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) terminal.complete(null);
                                else terminal.completeExceptionally(failure);
                            });
        } catch (RuntimeException | Error refusal) {
            terminal.completeExceptionally(refusal);
            throw refusal;
        }
        return terminal;
    }

    /**
     * Ends a failed activation in one {@code ingressLane} turn. Until that turn a new operation
     * joins and fails with it; after the turn a new operation starts its own activation. The failed
     * one keeps its place until its callers settled, because host stop waits for them. The turn
     * waits for a submitted first message, so its queue cleanup and its caller's cleanup never run
     * together.
     */
    private void failActivation(
            ActivationOperation candidate,
            CompletableFuture<CompletionStage<Void>> firstSubmission,
            Throwable failure) {
        firstSubmission.complete(CompletableFuture.completedFuture(null));
        firstSubmission
                .thenCompose(terminal -> terminal)
                .whenComplete(
                        (ignored, firstFailure) ->
                                ingressLane.runAsync(
                                        () -> {
                                            candidate.first = null;
                                            candidate.completeExceptionally(failure);
                                            return null;
                                        }));
    }

    /**
     * Waits until every joined operation has submitted its message to the closed queue. The {@code
     * ingressLane} turn that finds no further one also forgets the first operation, registers the
     * Ready Spot, starts opening the queue and completes the activation. An operation claimed
     * before that turn is therefore queued ahead of every later message, and one claimed after it
     * finds a completed activation.
     */
    private CompletionStage<Void> admitJoined(
            String spotId,
            ActivationOperation owner,
            Activation ready,
            Runnable register,
            Supplier<CompletionStage<Void>> openQueue,
            ActivationOperation submitted) {
        return ingressLane
                .runAsync(
                        () -> {
                            var tail = activations.get(spotId);
                            if (tail != null && tail != submitted) return new JoinTurn(tail, null);
                            owner.first = null;
                            register.run();
                            var opened = openQueue.get();
                            owner.complete(ready);
                            return new JoinTurn(null, opened);
                        })
                .thenCompose(
                        turn -> {
                            // Joined operations submit once the activation is complete.
                            owner.complete(ready);
                            return turn.joined() == null
                                    ? turn.opened()
                                    : turn.joined()
                                            .handle((value, failure) -> null)
                                            .thenCompose(
                                                    ignored ->
                                                            admitJoined(
                                                                    spotId,
                                                                    owner,
                                                                    ready,
                                                                    register,
                                                                    openQueue,
                                                                    turn.joined()));
                        });
    }

    CompletionStage<Void> admitExisting(
            String stableType,
            ZLinkServiceM6BWireCodec.InstanceRouteFence currentRoute,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage message,
            ZLinkBackendReceived received,
            Predicate<ZLinkServiceM6BWireCodec.InstanceRouteFence> stageIngress) {
        Registration registered = factories.get(stableType);
        InstanceSpotActivationHandler hook = registered == null ? null : registered.hook();
        return hook == null
                ? null
                : hook.admitExisting(currentRoute, message, received, stageIngress);
    }

    /** The reason to refuse a message on arrival, or null to let it claim its place. */
    RuntimeException arrivalRefusal(ZLinkInstanceActivationRequest envelope) {
        Registration registered = factories.get(envelope.stableType());
        return registered == null ? null : registered.hook().arrivalRefusal(envelope);
    }

    CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence> reserve(
            ZLinkInstanceActivationRequest envelope, ZLinkAuthorityReadResult authority) {
        Registration registered = factories.get(envelope.stableType());
        InstanceSpotActivationHandler hook = registered == null ? null : registered.hook();
        if (hook == null)
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Instance type is not registered"));
        return hook.reserve(envelope, authority);
    }

    boolean close(String spotId, long generation) {
        CompletableFuture<Activation> current = activations.get(spotId);
        if (current == null) {
            return false;
        }
        if (!current.isDone()) {
            // The Spot can be lost while its activation is still ending. A closed Spot must not
            // stay as the result that later operations join. The activation can end inside an
            // ingressLane turn, which must not close the Spot.
            current.whenCompleteAsync(
                    (ignored, failure) -> close(spotId, generation), applicationExecutor);
            return false;
        }
        Activation activation;
        try {
            activation = current.join();
        } catch (RuntimeException failure) {
            return false;
        }
        if (activation.spot().lifecycleGeneration() != generation
                || !activations.remove(spotId, current)) {
            return false;
        }
        activation.spot().close();
        return true;
    }

    CompletionStage<Void> terminals() {
        return CompletableFuture.allOf(
                activations.values().stream()
                        .map(operation -> operation.terminal)
                        .toArray(CompletableFuture[]::new));
    }

    void closeAll() {
        activations
                .values()
                .forEach(
                        current -> {
                            if (!current.isDone() || current.isCompletedExceptionally()) {
                                return;
                            }
                            current.join().spot().close();
                        });
        activations.clear();
        factories
                .values()
                .forEach(
                        registration -> {
                            if (registration.metrics() != null) registration.metrics().close();
                        });
        stableTypes.clear();
        factories.clear();
    }

    private String selectType(String spotId, String requestedType) {
        String stored = stableTypes.get(spotId);
        if (stored != null) {
            if (requestedType != null && !stored.equals(requestedType)) {
                Registration registration = factories.get(requestedType);
                if (registration != null && registration.metrics() != null)
                    registration.metrics().conflict("spot_type");
                throw new IllegalStateException(
                        "Instance Spot stable type does not match authority");
            }
            return stored;
        }
        if (requestedType != null) {
            requireType(requestedType);
            if (!factories.containsKey(requestedType)) {
                throw new IllegalStateException(
                        "Instance Spot type is not registered: " + requestedType);
            }
            return requestedType;
        }
        if (factories.size() != 1) {
            throw new IllegalStateException(
                    "Instance Spot type is required unless exactly one type is registered");
        }
        return factories.keySet().iterator().next();
    }

    private static void requireType(String value) {
        if (value == null
                || value.isBlank()
                || value.indexOf('\0') >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > 0xff) {
            throw new IllegalArgumentException("Instance Spot stable type must be text8");
        }
    }

    private static final class ActivationOperation extends CompletableFuture<Activation> {
        // Followers replace the registry tail to preserve arrival order. They all
        // refer to one first operation until the owner opens the queue or fails.
        private ActivationOperation leader = this;
        private volatile ZLinkServiceM6BWireCodec.InstanceSpotMessage first;
        final CompletableFuture<Void> terminal = new CompletableFuture<>();
    }

    private record Claim(
            ActivationOperation previous, ActivationOperation current, boolean duplicate) {}

    /** Either the joined operation still to wait for, or the queue being opened. */
    private record JoinTurn(ActivationOperation joined, CompletionStage<Void> opened) {}

    record Activation(String stableType, ZLinkBackendSpot spot) {}
}
