package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.ConnectionAttempt;
import systems.zlink.contracts.sockets.ConnectionAttemptState;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAdmissionExpectation;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerRouteObservation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry.Operation;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/** Owns connection admission for one registered remote request. */
public final class ZLinkJavaDurableRequest<P, T> {
    public static Throwable requestFailure(Throwable failure) {
        return ZLinkJavaRawMeshNode.requestFailure(failure);
    }

    public static boolean wasDefinitelyNotSubmitted(CompletionStage<?> request) {
        return request instanceof Operation<?> operation && operation.wasDefinitelyNotSubmitted();
    }

    @FunctionalInterface
    public interface Submit<T> {
        CompletionStage<?> apply(
                List<byte[]> frames,
                Duration remaining,
                CompletableFuture<Void> admission,
                BiConsumer<T, Throwable> terminal);
    }

    @FunctionalInterface
    interface PreparedSubmit<P, T> {
        CompletionStage<?> apply(
                P prepared,
                Duration remaining,
                CompletableFuture<Void> admission,
                BiConsumer<T, Throwable> terminal);
    }

    private static final CompletionStage<Void> SUBMITTING = CompletableFuture.completedStage(null);
    private static final Logger LOGGER = Logger.getLogger(ZLinkJavaDurableRequest.class.getName());
    private static final BooleanSupplier NEVER_FAIL_FAST = () -> false;
    private static final String DRAINING_SHUTTING_DOWN_MESSAGE =
            "remote request cannot start during shutdown";
    private final Supplier<P> prepare;
    private final PreparedSubmit<P, T> submit;
    private final Supplier<PeerRouteObservation> route;
    private final Function<Runnable, CompletionStage<Void>> owner;
    private final ZLinkServiceOperationRegistry operations;
    private final Operation<?> caller;
    private final BiConsumer<T, Throwable> terminal;
    private final CompletableFuture<Void> admission;
    private final Supplier<List<ConnectionAttempt>> connections;
    private final ZLinkTelemetryOwner.Host telemetryHost;
    private final BooleanSupplier failFastWhenDraining;
    private Map<Long, Long> baseline;
    private PeerAdmissionExpectation baselineExpectation;
    private CompletionStage<?> pending;
    private AutoCloseable observation;
    private Runnable abandon = () -> {};

    private ZLinkJavaDurableRequest(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            Supplier<PeerRouteObservation> route,
            Function<Runnable, CompletionStage<Void>> owner,
            ZLinkServiceOperationRegistry operations,
            Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            CompletableFuture<Void> admission,
            Supplier<List<ConnectionAttempt>> connections,
            ZLinkTelemetryOwner.Host telemetryHost,
            BooleanSupplier failFastWhenDraining) {
        this.telemetryHost = telemetryHost;
        this.failFastWhenDraining = Objects.requireNonNull(failFastWhenDraining, "failFast");
        this.connections = connections;
        this.admission = admission;
        this.prepare = prepare;
        this.submit = submit;
        this.route = route;
        this.owner = owner;
        this.operations = operations;
        this.caller = caller;
        this.terminal = terminal;
    }

    public static <T> CompletionStage<T> request(
            Supplier<List<byte[]>> prepare,
            Submit<T> submit,
            Supplier<PeerRouteObservation> route,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            Duration timeout,
            ZLinkServiceOperationRegistry operations) {
        return request(
                prepare,
                submit,
                route,
                observe,
                owner,
                timeout,
                operations,
                new CompletableFuture<>());
    }

    static <T> CompletionStage<T> request(
            Supplier<List<byte[]>> prepare,
            Submit<T> submit,
            Supplier<PeerRouteObservation> route,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            CompletableFuture<Void> requestAdmission) {
        return request(
                prepare,
                submit,
                route,
                observe,
                owner,
                timeout,
                operations,
                requestAdmission,
                List::of);
    }

    static <T> CompletionStage<T> request(
            Supplier<List<byte[]>> prepare,
            Submit<T> submit,
            Supplier<PeerRouteObservation> route,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            CompletableFuture<Void> requestAdmission,
            Supplier<List<ConnectionAttempt>> connections) {
        return request(
                prepare,
                submit::apply,
                route,
                observe,
                owner,
                timeout,
                operations,
                requestAdmission,
                connections,
                ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next()),
                null);
    }

    static <P, T> CompletionStage<T> request(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            Supplier<PeerRouteObservation> route,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            CompletableFuture<Void> requestAdmission,
            Supplier<List<ConnectionAttempt>> connections,
            Operation<T> caller,
            ZLinkTelemetryOwner.Host telemetryHost) {
        return request(
                prepare,
                submit,
                route,
                observe,
                owner,
                timeout,
                operations,
                requestAdmission,
                connections,
                caller,
                telemetryHost,
                NEVER_FAIL_FAST);
    }

    static <P, T> CompletionStage<T> request(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            Supplier<PeerRouteObservation> route,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            CompletableFuture<Void> requestAdmission,
            Supplier<List<ConnectionAttempt>> connections,
            Operation<T> caller,
            ZLinkTelemetryOwner.Host telemetryHost,
            BooleanSupplier failFastWhenDraining) {
        if (requestAdmission != null)
            requestAdmission.whenComplete(
                    (ignored, failure) -> {
                        if (failure == null) caller.markSubmissionAccepted();
                        else if (ZLinkJavaRawMeshNode.unwrap(failure)
                                instanceof ZlinkSubmitException) caller.markSubmissionRejected();
                    });
        if (requestAdmission != null)
            caller.whenComplete(
                    (reply, failure) -> {
                        if (failure == null) requestAdmission.complete(null);
                        else requestAdmission.completeExceptionally(failure);
                    });
        operations.<T>submitTerminal(
                caller.id(),
                timeout,
                terminal -> {
                    attempt(
                            prepare,
                            (prepared, remaining, admission, completed) -> {
                                if (!caller.tryMarkSubmissionStarted()) return SUBMITTING;
                                return submit.apply(prepared, remaining, admission, completed);
                            },
                            route,
                            connections,
                            observe,
                            owner,
                            operations,
                            caller,
                            terminal,
                            requestAdmission,
                            () -> {},
                            telemetryHost,
                            failFastWhenDraining);
                    return null;
                },
                ZLinkJavaDurableRequest::discardReply,
                caller);
        return caller;
    }

    private static void discardReply(Object reply) {
        if (reply instanceof ZLinkInternalMeshNode.UserSpotCreateResponse spot)
            Message.closeAll(spot.applicationReply());
        else if (reply instanceof ZLinkInternalMeshNode.CanonicalActorJoinReply join)
            Message.closeAll(join.applicationReply());
    }

    static <P, T> CompletionStage<?> attempt(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            Supplier<PeerRouteObservation> route,
            Supplier<List<ConnectionAttempt>> connections,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            ZLinkServiceOperationRegistry operations,
            Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            CompletableFuture<Void> admission,
            Runnable abandon,
            ZLinkTelemetryOwner.Host telemetryHost) {
        return attempt(
                prepare,
                submit,
                route,
                connections,
                observe,
                owner,
                operations,
                caller,
                terminal,
                admission,
                abandon,
                telemetryHost,
                NEVER_FAIL_FAST);
    }

    static <P, T> CompletionStage<?> attempt(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            Supplier<PeerRouteObservation> route,
            Supplier<List<ConnectionAttempt>> connections,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            ZLinkServiceOperationRegistry operations,
            Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            CompletableFuture<Void> admission,
            Runnable abandon,
            ZLinkTelemetryOwner.Host telemetryHost,
            BooleanSupplier failFastWhenDraining) {
        // A new request reads the observer's published route without entering its lane.
        // Only requests that need to wait allocate an observer and capture failure history.
        if (route.get().ready()) {
            if (submit(
                            prepare,
                            submit,
                            operations,
                            caller,
                            terminal,
                            admission,
                            failFastWhenDraining,
                            route)
                    != null) return caller;
            if (!operations.isPending(caller.id())) {
                abandon.run();
                return caller;
            }
        } else if (failFastWhenDraining.getAsBoolean()) {
            failDuringDrain(terminal, admission);
            abandon.run();
            return caller;
        }
        return waitForAdmission(
                prepare,
                submit,
                route,
                connections,
                observe,
                owner,
                operations,
                caller,
                terminal,
                admission,
                abandon,
                telemetryHost,
                failFastWhenDraining);
    }

    private static <P, T> CompletionStage<?> waitForAdmission(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            Supplier<PeerRouteObservation> route,
            Supplier<List<ConnectionAttempt>> connections,
            BiFunction<Runnable, Runnable, AutoCloseable> observe,
            Function<Runnable, CompletionStage<Void>> owner,
            ZLinkServiceOperationRegistry operations,
            Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            CompletableFuture<Void> admission,
            Runnable abandon,
            ZLinkTelemetryOwner.Host telemetryHost,
            BooleanSupplier failFastWhenDraining) {
        var request =
                new ZLinkJavaDurableRequest<>(
                        prepare,
                        submit,
                        route,
                        owner,
                        operations,
                        caller,
                        terminal,
                        admission,
                        connections,
                        telemetryHost,
                        failFastWhenDraining);
        request.abandon = abandon;
        caller.whenComplete((reply, failure) -> request.post(request::release));
        request.post(
                () -> {
                    if (!operations.isPending(caller.id())) return;
                    request.attempt();
                    if (!operations.isPending(caller.id()) || request.pending != null) return;
                    request.observation =
                            observe.apply(
                                    () -> request.post(request::attempt),
                                    () -> request.post(request::endTarget));
                    if (!operations.isPending(caller.id())) request.release();
                    else request.attempt();
                });
        return caller;
    }

    private void post(Runnable action) {
        try {
            owner.apply(action)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null)
                                    operations.completeExceptionally(caller.id(), failure);
                            });
        } catch (RuntimeException failure) {
            operations.completeExceptionally(caller.id(), failure);
        }
    }

    private void attempt() {
        if (!operations.isPending(caller.id()) || pending != null) return;
        var currentRoute = route.get();
        var current =
                baseline == null && currentRoute.ready()
                        ? List.<ConnectionAttempt>of()
                        : connections.get();
        var expectation = currentRoute.expectation();
        if (baselineExpectation != null
                && (expectation == null
                        || baselineExpectation.lifecycleGeneration()
                                != expectation.lifecycleGeneration()
                        || !baselineExpectation.endpoint().equals(expectation.endpoint())
                        || !baselineExpectation
                                .securityIdentity()
                                .equals(expectation.securityIdentity()))) {
            endTarget();
            return;
        }
        if (baseline != null) {
            for (var previous : baseline.entrySet()) {
                if (current.stream()
                        .noneMatch(
                                attempt ->
                                        attempt.intentId() == previous.getKey()
                                                && attempt.lastFailureId()
                                                        == previous.getValue())) {
                    endTarget();
                    return;
                }
            }
            if (baseline.isEmpty() && !current.isEmpty()) {
                if (current.stream().anyMatch(attempt -> attempt.lastFailureId() != 0)) {
                    endTarget();
                    return;
                }
            }
        }
        // Only a new request with an already admitted selected route bypasses past failures.
        if (!currentRoute.ready()) {
            if (failFastWhenDraining.getAsBoolean()) {
                failDuringDrain(terminal, admission);
                return;
            }
            // Waiting starts with the observer: a removal before it would otherwise be missed.
            if (observation == null) return;
            if (baselineExpectation == null) baselineExpectation = expectation;
            if (currentRoute.selectedGeneration() == 0
                    && current.stream()
                            .anyMatch(
                                    attempt ->
                                            attempt.state()
                                                    == ConnectionAttemptState.ATTEMPT_FAILED)) {
                endTarget();
                return;
            }
            if (baseline == null || baseline.isEmpty())
                baseline =
                        current.stream()
                                .collect(
                                        Collectors.toUnmodifiableMap(
                                                ConnectionAttempt::intentId,
                                                ConnectionAttempt::lastFailureId));
            return;
        }
        // Mark the operation before submit: a synchronous terminal must not abandon its frames.
        pending = SUBMITTING;
        pending =
                submit(
                        prepare,
                        submit,
                        operations,
                        caller,
                        terminal,
                        admission,
                        failFastWhenDraining,
                        route);
        if (pending == null && !operations.isPending(caller.id())) release();
    }

    private static <P, T> CompletionStage<?> submit(
            Supplier<P> prepare,
            PreparedSubmit<P, T> submit,
            ZLinkServiceOperationRegistry operations,
            Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            CompletableFuture<Void> admission,
            BooleanSupplier failFastWhenDraining,
            Supplier<PeerRouteObservation> route) {
        Duration remaining = operations.remainingTimeout(caller.id());
        if (remaining.isZero() || !operations.isPending(caller.id())) return null;
        if (failFastWhenDraining.getAsBoolean() && !route.get().ready()) {
            failDuringDrain(terminal, admission);
            return null;
        }
        caller.requestProgress().peerAdmitted();
        try {
            P prepared = prepare.get();
            if (prepared == null) return null;
            remaining = operations.remainingTimeout(caller.id());
            if (remaining.isZero() || !operations.isPending(caller.id())) return null;
            if (failFastWhenDraining.getAsBoolean() && !route.get().ready()) {
                failDuringDrain(terminal, admission);
                return null;
            }
            return Objects.requireNonNull(
                    submit.apply(
                            prepared,
                            remaining,
                            admission,
                            (reply, failure) ->
                                    terminal.accept(
                                            reply,
                                            failure == null
                                                    ? null
                                                    : terminalFailure(caller, failure))),
                    "binding request");
        } catch (RuntimeException failure) {
            terminal.accept(null, terminalFailure(caller, failure));
            return SUBMITTING;
        }
    }

    private static <T> void failDuringDrain(
            BiConsumer<T, Throwable> terminal, CompletableFuture<Void> admission) {
        var failure =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN, DRAINING_SHUTTING_DOWN_MESSAGE);
        if (admission != null) {
            admission.completeExceptionally(failure);
        }
        terminal.accept(null, failure);
    }

    private static Throwable terminalFailure(Operation<?> caller, Throwable failure) {
        Throwable cause = ZLinkJavaRawMeshNode.unwrap(failure);
        if (cause instanceof ZlinkSubmitException) caller.markSubmissionRejected();
        return cause instanceof ZlinkSubmitException submit
                        && submit.getResult() == SubmitResult.NOT_ADMITTED
                ? cause
                : requestFailure(cause);
    }

    private void endTarget() {
        terminal.accept(
                null,
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "remote request connection admission ended"));
    }

    private void release() {
        if (pending == null) {
            var cleanup = abandon;
            abandon = () -> {};
            cleanup.run();
        }
        if (observation != null) {
            try {
                observation.close();
            } catch (Exception failure) {
                ZLinkTelemetryOwner.log(
                        telemetryHost,
                        LOGGER,
                        Level.WARNING,
                        () -> "durable request observer cleanup failed",
                        failure);
            }
            observation = null;
        }
    }
}
