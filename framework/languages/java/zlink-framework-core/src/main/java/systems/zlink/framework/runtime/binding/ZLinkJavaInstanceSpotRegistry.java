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
import java.util.function.Consumer;
import java.util.function.Function;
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
    final Map<String, ActivationOperation> activations = new ConcurrentHashMap<>();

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
            Consumer<Throwable> onFailure) {
        Objects.requireNonNull(spotId, "spotId");
        Objects.requireNonNull(route, "route");
        return activate(
                spotId,
                requestedType,
                deadlineUnixMs,
                () -> CompletableFuture.completedFuture(null),
                ignored -> CompletableFuture.completedFuture(route),
                enqueueFirst,
                0L,
                true,
                null,
                null,
                onFailure);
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
                () -> CompletableFuture.completedFuture(null),
                ignored -> authority.get(),
                enqueueFirst,
                payloadBytes,
                request,
                null);
    }

    /**
     * Joins the activation in progress, or starts one. Messages arrive here on the application
     * lane. The claim is made before this returns, and an operation that finds the Spot Ready
     * submits its message before this returns, so the next task of that lane follows both.
     *
     * <p>Only the message that starts an activation calls {@code read}. That Store call holds no
     * activation admission, and host stop does not wait for it.
     */
    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> read,
            Function<
                            ZLinkAuthorityReadResult,
                            CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>>
                    reserve,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes,
            boolean request,
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived received) {
        return activate(
                spotId,
                requestedType,
                deadlineUnixMs,
                read,
                reserve,
                enqueueFirst,
                payloadBytes,
                request,
                received,
                null,
                null);
    }

    CompletionStage<Activation> activate(
            String spotId,
            String requestedType,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> read,
            Function<
                            ZLinkAuthorityReadResult,
                            CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>>
                    reserve,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            long payloadBytes,
            boolean request,
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived received,
            Runnable onAdmitted,
            Consumer<Throwable> onFailure) {
        Objects.requireNonNull(spotId, "spotId");
        String selected = selectType(spotId, requestedType);
        ActivationOperation candidate = new ActivationOperation();
        candidate.onAdmitted = onAdmitted;
        var claim =
                ingressLane.awaitResult(
                        () -> {
                            String recorded = stableTypes.putIfAbsent(spotId, selected);
                            if (recorded != null && !recorded.equals(selected))
                                throw stableTypeConflict(selected);
                            candidate.unconfirmedType = recorded == null;
                            var previous = activations.get(spotId);
                            // The callers of a failed activation can still be settling behind its
                            // tail. A new operation starts over instead of joining them.
                            var current =
                                    previous != null && previous.leader.ended() ? null : previous;
                            if (current == null) {
                                candidate.first =
                                        received == null
                                                ? null
                                                : received.activationMessage().orElse(null);
                                candidate.stopBehindRead =
                                        previous == null
                                                ? CompletableFuture.completedFuture(null)
                                                : previous.terminal;
                            } else {
                                candidate.leader = current.leader;
                                var first = candidate.leader.first;
                                if (first != null
                                        && received != null
                                        && received.activationMessage()
                                                .filter(first::sameOperation)
                                                .isPresent()) {
                                    return new Claim(previous, current, true, false);
                                }
                            }
                            boolean duringRead;
                            synchronized (candidate.leader) {
                                duringRead =
                                        current != null && current.leader.stopBehindRead != null;
                                if (duringRead) current.next = candidate;
                            }
                            activations.put(spotId, candidate);
                            return new Claim(previous, current, false, duringRead);
                        });
        if (claim.duplicate()) {
            received.close();
            return CompletableFuture.completedFuture(null);
        }
        var previous = claim.previous();
        var current = claim.current();
        if (current != null && !claim.duringRead()) {
            admitOperation(candidate);
        }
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
                        read,
                        reserve,
                        enqueueFirst,
                        candidate,
                        current,
                        claim.duringRead(),
                        payloadBytes,
                        request);
        if (onFailure != null) {
            result =
                    result.whenComplete(
                            (activation, activationFailure) -> {
                                if (activationFailure != null) {
                                    onFailure.accept(activationFailure);
                                }
                            });
        }
        // Host stop waits for these terminals, so a restarted activation still follows the one it
        // replaced.
        CompletableFuture.allOf(
                        previous == null
                                ? CompletableFuture.completedFuture(null)
                                : previous.terminal,
                        result.handle((value, failure) -> null).toCompletableFuture())
                .whenComplete(
                        (value, failure) -> {
                            // The messages of a failed read end before their operations do.
                            if (candidate.leader.ended()) activations.remove(spotId, candidate);
                            candidate.terminal.complete(null);
                        });
        return result;
    }

    private static void admitOperation(ActivationOperation operation) {
        var onAdmitted = operation.onAdmitted;
        operation.onAdmitted = null;
        if (onAdmitted != null) onAdmitted.run();
    }

    private CompletionStage<Activation> activateRegistered(
            String spotId,
            String selected,
            long deadlineUnixMs,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> read,
            Function<
                            ZLinkAuthorityReadResult,
                            CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>>
                    reserve,
            BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            ActivationOperation candidate,
            ActivationOperation current,
            boolean duringRead,
            long payloadBytes,
            boolean request) {
        // The registry can be closed while the Store is read.
        var registration = factories.get(selected);
        var metrics = registration.metrics();
        boolean cold = current == null || !current.isDone();
        long startedNanos = current == null && metrics != null ? System.nanoTime() : 0L;
        // A failed read runs no application work, so its messages end on the thread that ended the
        // read. Host stop ends the Store before its records, and does not wait for the read.
        Executor continuation =
                task -> {
                    if (candidate.leader.readFailed) task.run();
                    else applicationExecutor.execute(task);
                };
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
                            // The end of a failed read reaches every joined operation itself.
                            if (!candidate.leader.readFailed)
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
                            // The first message's read stands for the read of every message that
                            // arrived meanwhile, which refuses a request that expired by then.
                            var expired =
                                    duringRead
                                            ? registration
                                                    .hook()
                                                    .expiryRefusal(request, deadlineUnixMs)
                                            : null;
                            if (expired != null) throw expired;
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
            else current.whenCompleteAsync(join, continuation);
            return result;
        }
        // Settled once, either by submitting the first message to the queue or by a failure that
        // comes before it. A submitted message ends only through its queue terminal.
        var firstSubmission = new CompletableFuture<CompletionStage<Void>>();
        try {
            Function<ZLinkAuthorityReadResult, CompletionStage<Activation>> start =
                    authority ->
                            reserve.apply(authority)
                                    .thenComposeAsync(
                                            route -> {
                                                candidate.unconfirmedType = false;
                                                ZLinkBackendSpot spot =
                                                        registration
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
                                                return registration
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
            read.get()
                    .thenApply(
                            authority -> {
                                ActivationOperation waiters;
                                synchronized (candidate) {
                                    candidate.stopBehindRead = null;
                                    waiters = candidate;
                                }
                                for (var op = waiters; op != null; ) {
                                    var next = op.next;
                                    op.next = null;
                                    admitOperation(op);
                                    op = next;
                                }
                                return authority;
                            })
                    .thenCompose(
                            authority -> registration.hook().admit(() -> start.apply(authority)))
                    .whenComplete(
                            (value, failure) -> {
                                if (failure == null) candidate.complete(value);
                                else if (candidate.stopBehindRead != null)
                                    failRead(spotId, candidate, failure);
                                else failActivation(spotId, candidate, firstSubmission, failure);
                            });
        } catch (RuntimeException | Error failure) {
            failRead(spotId, candidate, failure);
        }
        // A failure settles inside an ingressLane turn, so its callers continue elsewhere.
        return observed.handleAsync(
                        (value, failure) ->
                                failure == null
                                        ? firstSubmission
                                                .thenCompose(terminal -> terminal)
                                                .thenApply(ignored -> value)
                                        : CompletableFuture.<Activation>failedFuture(failure),
                        continuation)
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
     * together. A type that no authority confirmed ends in the same turn, so it neither stays nor
     * replaces the type of a new activation.
     */
    private void failActivation(
            String spotId,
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
                                            forget(spotId, candidate);
                                            candidate.completeExceptionally(failure);
                                            return null;
                                        }));
    }

    /**
     * Ends the operations of a failed first read. As in {@link #failActivation}, one turn separates
     * them from a new activation. They end outside that turn and one by one, because their callers
     * run directly.
     */
    private void failRead(String spotId, ActivationOperation candidate, Throwable failure) {
        ingressLane
                .runNowOrQueue(
                        () -> {
                            forget(spotId, candidate);
                            candidate.readFailed = true;
                            candidate.stopBehindRead = null;
                            return null;
                        })
                .thenRun(
                        () -> {
                            for (var ended = candidate; ended != null; ended = ended.next)
                                ended.completeExceptionally(failure);
                        });
    }

    private void forget(String spotId, ActivationOperation failed) {
        failed.first = null;
        if (failed.unconfirmedType) stableTypes.remove(spotId);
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

    /** Why a cold message is refused when its turn comes, or null to let it claim its place. */
    RuntimeException expiryRefusal(ZLinkInstanceActivationRequest envelope) {
        Registration registered = factories.get(envelope.stableType());
        return registered == null
                ? null
                : registered.hook().expiryRefusal(envelope.request(), envelope.deadlineUnixMs());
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

    /** What host stop waits for. Work behind an unanswered Store read has not started yet. */
    CompletionStage<Void> terminals() {
        return CompletableFuture.allOf(
                activations.values().stream()
                        .map(
                                operation -> {
                                    var behindRead = operation.leader.stopBehindRead;
                                    return behindRead == null ? operation.terminal : behindRead;
                                })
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
            if (requestedType != null && !stored.equals(requestedType))
                throw stableTypeConflict(requestedType);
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

    private IllegalStateException stableTypeConflict(String requestedType) {
        Registration registration = factories.get(requestedType);
        if (registration != null && registration.metrics() != null)
            registration.metrics().conflict("spot_type");
        return new IllegalStateException("Instance Spot stable type does not match authority");
    }

    private static void requireType(String value) {
        if (value == null
                || value.isBlank()
                || value.indexOf('\0') >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > 0xff) {
            throw new IllegalArgumentException("Instance Spot stable type must be text8");
        }
    }

    static final class ActivationOperation extends CompletableFuture<Activation> {
        // Followers replace the registry tail to preserve arrival order. They all
        // refer to one first operation until the owner opens the queue or fails.
        private ActivationOperation leader = this;
        private volatile ZLinkServiceM6BWireCodec.InstanceSpotMessage first;
        // This activation recorded the Spot ID's type, and no authority has confirmed it yet.
        private volatile boolean unconfirmedType;
        // What host stop waits for while the first operation reads the Store: the activation that
        // this one replaced. Null once the read ended.
        private volatile CompletableFuture<Void> stopBehindRead;
        // The operation that joined behind this one during the read. The ingressLane links it.
        private volatile ActivationOperation next;
        private volatile Runnable onAdmitted;
        private volatile boolean readFailed;
        final CompletableFuture<Void> terminal = new CompletableFuture<>();

        private boolean ended() {
            return readFailed || isCompletedExceptionally();
        }
    }

    private record Claim(
            ActivationOperation previous,
            ActivationOperation current,
            boolean duplicate,
            boolean duringRead) {}

    /** Either the joined operation still to wait for, or the queue being opened. */
    private record JoinTurn(ActivationOperation joined, CompletionStage<Void> opened) {}

    record Activation(String stableType, ZLinkBackendSpot spot) {}
}
