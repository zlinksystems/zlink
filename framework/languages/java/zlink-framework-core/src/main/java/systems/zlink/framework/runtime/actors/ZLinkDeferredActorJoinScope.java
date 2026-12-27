package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Handler-local registration scope for deferred Actor membership transitions. */
final class ZLinkDeferredActorJoinScope {
    private static final Object LEGACY_RUNTIME_SCOPE = new Object();
    private static final ConcurrentMap<ActorScopeKey, State> ACTIVE_ACTOR_SCOPES =
            new ConcurrentHashMap<>();
    private static final Set<State> ACTIVE_HANDLER_SCOPES = ConcurrentHashMap.newKeySet();

    private ZLinkDeferredActorJoinScope() {}

    static Object legacyRuntimeScope() {
        return LEGACY_RUNTIME_SCOPE;
    }

    static State current() {
        return (State)
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentDeferredActorJoin();
    }

    static Scope enter(String actorId) {
        return enter(LEGACY_RUNTIME_SCOPE, actorId, actorId);
    }

    static Scope enter(Object runtimeScope, Object actorIncarnation, String actorId) {
        return enter(
                runtimeScope,
                actorIncarnation,
                actorId,
                candidate -> Objects.equals(actorId, candidate),
                true);
    }

    static Scope enterHandler(Predicate<String> actorAllowed) {
        return enterHandler(LEGACY_RUNTIME_SCOPE, actorAllowed);
    }

    static Scope enterHandler(Object runtimeScope, Predicate<String> actorAllowed) {
        return enter(
                runtimeScope,
                null,
                null,
                Objects.requireNonNull(actorAllowed, "actorAllowed"),
                false);
    }

    private static Scope enter(
            Object runtimeScope,
            Object actorIncarnation,
            String dispatchActorId,
            Predicate<String> actorAllowed,
            boolean actorScope) {
        ThreadLocal<Object> local =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .deferredActorJoinThreadLocal();
        Object previous = local.get();
        ActorScopeKey actorKey =
                actorScope
                        ? new ActorScopeKey(
                                Objects.requireNonNull(runtimeScope, "runtimeScope"),
                                Objects.requireNonNull(actorIncarnation, "actorIncarnation"),
                                Objects.requireNonNull(dispatchActorId, "dispatchActorId"))
                        : null;
        State state = new State(runtimeScope, actorKey, actorAllowed);
        if (actorScope) {
            State active = ACTIVE_ACTOR_SCOPES.putIfAbsent(actorKey, state);
            if (active != null) {
                state = active;
            }
        }
        if (!actorScope) {
            ACTIVE_HANDLER_SCOPES.add(state);
        }
        local.set(state);
        return new Scope(local, previous, state);
    }

    static void register(
            String actorId, long deadlineNanos, Supplier<CompletionStage<Void>> operation) {
        register(LEGACY_RUNTIME_SCOPE, actorId, actorId, deadlineNanos, operation, null, () -> {});
    }

    static void registerWithActorBarrier(
            String actorId,
            long deadlineNanos,
            Supplier<CompletionStage<Void>> operation,
            Function<Supplier<CompletionStage<Void>>, CompletionStage<Void>> actorMailbox) {
        registerWithActorBarrier(
                LEGACY_RUNTIME_SCOPE,
                actorId,
                actorId,
                deadlineNanos,
                operation,
                actorMailbox,
                () -> {});
    }

    static void registerWithActorBarrier(
            Object runtimeScope,
            Object actorIncarnation,
            String actorId,
            long deadlineNanos,
            Supplier<CompletionStage<Void>> operation,
            Function<Supplier<CompletionStage<Void>>, CompletionStage<Void>> actorMailbox,
            Runnable releaseClaim) {
        register(
                runtimeScope,
                actorIncarnation,
                actorId,
                deadlineNanos,
                operation,
                Objects.requireNonNull(actorMailbox, "actorMailbox"),
                Objects.requireNonNull(releaseClaim, "releaseClaim"));
    }

    private static void register(
            Object runtimeScope,
            Object actorIncarnation,
            String actorId,
            long deadlineNanos,
            Supplier<CompletionStage<Void>> operation,
            Function<Supplier<CompletionStage<Void>>, CompletionStage<Void>> actorMailbox,
            Runnable releaseClaim) {
        ActorScopeKey actorKey =
                new ActorScopeKey(
                        Objects.requireNonNull(runtimeScope, "runtimeScope"),
                        Objects.requireNonNull(actorIncarnation, "actorIncarnation"),
                        Objects.requireNonNull(actorId, "actorId"));
        State state = current();
        if (state != null && !state.matches(runtimeScope, actorKey, actorId)) {
            state = null;
        }
        if (state == null) {
            state = ACTIVE_ACTOR_SCOPES.get(actorKey);
        }
        if (state == null) {
            State matched = null;
            for (State candidate : ACTIVE_HANDLER_SCOPES) {
                if (!candidate.matches(runtimeScope, actorKey, actorId)) {
                    continue;
                }
                if (matched != null && matched != candidate) {
                    throw failure(
                            ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                            "Actor join defer matches more than one open handler scope");
                }
                matched = candidate;
            }
            state = matched;
        }
        if (state == null) {
            throw failure(
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                    "Actor join defer is only valid in an open Framework handler scope");
        }
        synchronized (state) {
            if (state.intents == null) {
                throw failure(
                        ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                        "Actor join handler registration scope is closed");
            }
            if (!state.accepts(actorId)) {
                throw failure(
                        ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                        "Actor join defer must target a local Actor allowed by the current"
                                + " handler");
            }
            for (Intent intent : state.intents) {
                if (intent.actorId.equals(actorId)) {
                    throw failure(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Actor already has a pending membership transition");
                }
            }
            Supplier<CompletionStage<Void>> join = () -> neutralize(operation, releaseClaim);
            if (actorMailbox == null) {
                state.intents.add(new Intent(actorId, join::get, releaseClaim));
                return;
            }
            CompletableFuture<Boolean> activation = new CompletableFuture<>();
            CompletionStage<Void> barrier;
            try {
                barrier =
                        actorMailbox.apply(
                                () ->
                                        ZLinkSerialExecutionQueue.yieldCurrent(activation)
                                                .thenCompose(
                                                        active ->
                                                                active
                                                                        ? join.get()
                                                                        : CompletableFuture
                                                                                .completedFuture(
                                                                                        null)));
            } catch (RuntimeException error) {
                releaseClaim.run();
                throw error;
            }
            state.intents.add(
                    new Intent(
                            actorId,
                            () -> {
                                activation.complete(true);
                                barrier.exceptionally(
                                        error -> {
                                            releaseClaim.run();
                                            return null;
                                        });
                            },
                            () -> {
                                releaseClaim.run();
                                activation.complete(false);
                            }));
        }
    }

    private static ZLinkFrameworkException failure(ZLinkFrameworkErrorKind kind, String message) {
        return new ZLinkFrameworkException(kind, message);
    }

    /** The Actor owns completion and releases its claim before the next mailbox turn. */
    private static CompletionStage<Void> neutralize(
            Supplier<CompletionStage<Void>> execute, Runnable releaseClaim) {
        return CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> execute.get())
                .handle(
                        (ignored, error) -> {
                            releaseClaim.run();
                            return null;
                        });
    }

    static final class Scope implements AutoCloseable {
        private final ThreadLocal<Object> local;
        private final Object previous;
        private final State state;
        private boolean closed;
        private boolean finished;

        private Scope(ThreadLocal<Object> local, Object previous, State state) {
            this.local = local;
            this.previous = previous;
            this.state = state;
        }

        CompletionStage<Void> finish(
                CompletionStage<?> handler, Supplier<CompletionStage<Void>> failureObserver) {
            finished = true;
            synchronized (state) {
                if (state.finishStarted) {
                    return handler.thenApply(ignored -> null);
                }
                state.finishStarted = true;
            }
            return handler.handle((ignored, error) -> error)
                    .thenCompose(
                            error -> {
                                state.settle(error == null);
                                if (error != null) {
                                    CompletionStage<Void> observed =
                                            failureObserver == null
                                                    ? CompletableFuture.completedFuture(null)
                                                    : failureObserver.get();
                                    return observed.thenCompose(
                                            nothing ->
                                                    CompletableFuture.failedFuture(unwrap(error)));
                                }
                                return CompletableFuture.completedFuture(null);
                            });
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            if (!finished) {
                state.settle(false);
            }
            if (previous == null) {
                local.remove();
            } else {
                local.set(previous);
            }
        }
    }

    static final class State {
        private final Object runtimeScope;
        private final ActorScopeKey actorKey;
        private final Predicate<String> actorAllowed;
        private List<Intent> intents = new ArrayList<>();
        private boolean finishStarted;

        private State(Object runtimeScope, ActorScopeKey actorKey, Predicate<String> actorAllowed) {
            this.runtimeScope = Objects.requireNonNull(runtimeScope, "runtimeScope");
            this.actorKey = actorKey;
            this.actorAllowed = Objects.requireNonNull(actorAllowed, "actorAllowed");
        }

        private boolean accepts(String actorId) {
            return actorId != null && actorAllowed.test(actorId);
        }

        private boolean matches(
                Object candidateRuntimeScope, ActorScopeKey candidateActorKey, String actorId) {
            if (runtimeScope != candidateRuntimeScope || !accepts(actorId)) {
                return false;
            }
            return actorKey == null || actorKey.equals(candidateActorKey);
        }

        void settle(boolean activate) {
            List<Intent> pending;
            synchronized (this) {
                if (intents == null) return;
                pending = intents;
                intents = null;
            }
            if (actorKey == null) {
                ACTIVE_HANDLER_SCOPES.remove(this);
            } else {
                ACTIVE_ACTOR_SCOPES.remove(actorKey, this);
            }
            // Open the reserved barriers in registration order. Each Actor owns its own turn.
            for (Intent intent : pending) {
                (activate ? intent.activate : intent.discard).run();
            }
        }
    }

    private record Intent(String actorId, Runnable activate, Runnable discard) {}

    private record ActorScopeKey(Object runtimeScope, Object actorIncarnation, String actorId) {}

    private static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null
                ? error.getCause()
                : error;
    }
}
