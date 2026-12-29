package systems.zlink.framework.runtime.internal.handlers;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

/** Internal handler state that coroutine adapters must restore on every resume. */
public final class ZLinkSuspendInvocationContext {
    private static final ThreadLocal<Object> ENTRY_SPOT_DISPATCH = new ThreadLocal<>();
    private static final ThreadLocal<Object> SPOT_OUTBOUND = new ThreadLocal<>();
    private static final ThreadLocal<String> ACTOR_DISPATCH = new ThreadLocal<>();
    private static final ThreadLocal<Object> DEFERRED_ACTOR_JOIN = new ThreadLocal<>();
    private static final ThreadLocal<Object> SERIAL_EXECUTION_TURN = new ThreadLocal<>();
    private static final ThreadLocal<ApplicationExecution> APPLICATION_EXECUTION =
            new ThreadLocal<>();

    private ZLinkSuspendInvocationContext() {}

    public record Snapshot(
            Object entrySpotDispatch,
            Object spotOutbound,
            String actorDispatch,
            Object deferredActorJoin,
            Object serialExecutionTurn,
            ApplicationExecution applicationExecution) {}

    public static boolean isEmpty() {
        return ENTRY_SPOT_DISPATCH.get() == null
                && SPOT_OUTBOUND.get() == null
                && ACTOR_DISPATCH.get() == null
                && DEFERRED_ACTOR_JOIN.get() == null
                && SERIAL_EXECUTION_TURN.get() == null
                && APPLICATION_EXECUTION.get() == null;
    }

    public static Snapshot snapshot() {
        return new Snapshot(
                ENTRY_SPOT_DISPATCH.get(),
                SPOT_OUTBOUND.get(),
                ACTOR_DISPATCH.get(),
                DEFERRED_ACTOR_JOIN.get(),
                SERIAL_EXECUTION_TURN.get(),
                APPLICATION_EXECUTION.get());
    }

    public static void restore(Snapshot snapshot) {
        set(ENTRY_SPOT_DISPATCH, snapshot.entrySpotDispatch());
        set(SPOT_OUTBOUND, snapshot.spotOutbound());
        set(ACTOR_DISPATCH, snapshot.actorDispatch());
        set(DEFERRED_ACTOR_JOIN, snapshot.deferredActorJoin());
        set(SERIAL_EXECUTION_TURN, snapshot.serialExecutionTurn());
        set(APPLICATION_EXECUTION, snapshot.applicationExecution());
    }

    public static Object currentEntrySpotDispatch() {
        return ENTRY_SPOT_DISPATCH.get();
    }

    public static Object currentSpotOutbound() {
        return SPOT_OUTBOUND.get();
    }

    public static String currentActorDispatch() {
        return ACTOR_DISPATCH.get();
    }

    public static Object currentDeferredActorJoin() {
        return DEFERRED_ACTOR_JOIN.get();
    }

    public static ThreadLocal<Object> deferredActorJoinThreadLocal() {
        return DEFERRED_ACTOR_JOIN;
    }

    public static Object currentSerialExecutionTurn() {
        return SERIAL_EXECUTION_TURN.get();
    }

    public static ApplicationExecution currentApplicationExecution() {
        return APPLICATION_EXECUTION.get();
    }

    public static Scope enterEntrySpotDispatch(Object context) {
        return enter(ENTRY_SPOT_DISPATCH, context);
    }

    public static Scope enterSpotOutbound(Object outbound) {
        return enter(SPOT_OUTBOUND, outbound);
    }

    public static Scope enterActorDispatch(String actorId) {
        return enter(ACTOR_DISPATCH, actorId);
    }

    public static Scope enterSerialExecutionTurn(Object turn) {
        return enter(SERIAL_EXECUTION_TURN, turn);
    }

    /**
     * Replaces the current serial execution turn without allocating a {@link Scope}. Restore with
     * {@link #restoreSerialExecutionTurn(Object)} in a {@code finally} block.
     */
    public static Object swapSerialExecutionTurn(Object turn) {
        Object previous = SERIAL_EXECUTION_TURN.get();
        SERIAL_EXECUTION_TURN.set(turn);
        return previous;
    }

    /**
     * Restores the value returned by {@link #swapSerialExecutionTurn(Object)} without removing the
     * {@code ThreadLocalMap} slot.
     */
    public static void restoreSerialExecutionTurn(Object previous) {
        SERIAL_EXECUTION_TURN.set(previous);
    }

    public static Scope enterApplicationExecution(ApplicationExecution execution) {
        return enter(APPLICATION_EXECUTION, execution);
    }

    public static void requireYieldAllowed(String operation) {
        Object turn = SERIAL_EXECUTION_TURN.get();
        if (!(turn instanceof YieldAdmission admission)) {
            throw invalid(operation + " yield requires an active application turn");
        }
        admission.requireYieldAllowed(operation);
    }

    /** Admission belongs to the serial turn; coroutine adapters only propagate its carrier. */
    public interface YieldAdmission {
        void requireYieldAllowed(String operation);
    }

    /** A coroutine adapter owns its cancellable links and removes each one at completion. */
    public interface ShutdownSignal {
        Scope register(Runnable cancel);

        void expire();
    }

    public interface ShutdownSource {
        Scope onShutdown(
                Runnable cancel,
                java.util.function.Supplier<ZLinkSuspendInvocationContext.ShutdownSignal> signal);

        default boolean shutdownStarted() {
            return false;
        }
    }

    /** Gate-free record context, also carried by coroutine resumes and managed completions. */
    public interface ApplicationTurn extends ShutdownSource {
        default Scope onShutdown(
                Runnable cancel,
                java.util.function.Supplier<ZLinkSuspendInvocationContext.ShutdownSignal> signal) {
            return () -> {};
        }

        systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext.Scope
                enterApplicationJob();

        <T> T call(java.util.function.Supplier<T> operation);

        default void execute(Runnable command) {
            call(
                    () -> {
                        command.run();
                        return null;
                    });
        }

        <T> java.util.concurrent.CompletionStage<T> manage(
                java.util.concurrent.CompletionStage<T> stage);
    }

    public static <T> T rejectYield(String operation) {
        throw invalid(operation + " does not support yield");
    }

    public static void rejectAfterRelocationReady(String operation) {
        ApplicationExecution execution = APPLICATION_EXECUTION.get();
        if (execution != null && execution.relocationReadyDeferred()) {
            throw invalid(
                    operation
                            + " cannot start after relocationReady().defer() "
                            + "in the same Spot turn");
        }
    }

    public static void validateSpotRequest(String targetSpotId, boolean releaseTurn) {
        if (releaseTurn) {
            requireYieldAllowed("Spot request");
            return;
        }
        ApplicationExecution execution = APPLICATION_EXECUTION.get();
        if (execution != null
                && execution.sharedSpotGate()
                && execution.spotId().equals(targetSpotId)) {
            throw invalid(
                    "Awaiting a request to the current Spot would wait on the "
                            + "same execution gate");
        }
    }

    public static void validateActorRequest(String targetActorId, boolean releaseTurn) {
        ApplicationExecution execution = APPLICATION_EXECUTION.get();
        if (execution != null) {
            if (targetActorId.equals(execution.actorId())) {
                throw invalid(
                        "Awaiting a request to the current Actor would wait on its FIFO claim");
            }
            if (!releaseTurn
                    && execution.sharedSpotGate()
                    && execution.memberActor().test(targetActorId)) {
                throw invalid(
                        "Awaiting a request to a member Actor would wait on the same Spot gate");
            }
        }
        if (releaseTurn) {
            requireYieldAllowed("Actor request");
        }
    }

    public static void rejectCurrentActorJoinWait(String actorId) {
        ApplicationExecution execution = APPLICATION_EXECUTION.get();
        if (execution != null
                && execution.sharedSpotGate()
                && actorId != null
                && actorId.equals(execution.actorId())) {
            throw invalid(
                    "Awaiting the current Actor join would wait on the same " + "User Spot gate");
        }
    }

    private static ZLinkFrameworkException invalid(String message) {
        return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.INVALID_OPERATION, message);
    }

    private static <T> Scope enter(ThreadLocal<T> local, T value) {
        T previous = local.get();
        set(local, value);
        return () -> set(local, previous);
    }

    private static <T> void set(ThreadLocal<T> local, T value) {
        if (value == null) local.remove();
        else local.set(value);
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    public static final class ApplicationExecution {
        private final String spotId;
        private final String actorId;
        private final boolean sharedSpotGate;
        private final boolean yieldAllowed;
        private final boolean relocationReadyAllowed;
        private final Predicate<String> memberActor;
        private final AtomicBoolean relocationReadyDeferred = new AtomicBoolean();

        public ApplicationExecution(
                String spotId,
                String actorId,
                boolean sharedSpotGate,
                boolean yieldAllowed,
                Predicate<String> memberActor) {
            this(spotId, actorId, sharedSpotGate, yieldAllowed, false, memberActor);
        }

        public ApplicationExecution(
                String spotId,
                String actorId,
                boolean sharedSpotGate,
                boolean yieldAllowed,
                boolean relocationReadyAllowed,
                Predicate<String> memberActor) {
            this.spotId = Objects.requireNonNull(spotId, "spotId");
            this.actorId = actorId;
            this.sharedSpotGate = sharedSpotGate;
            this.yieldAllowed = yieldAllowed;
            this.relocationReadyAllowed = relocationReadyAllowed;
            this.memberActor = memberActor == null ? ignored -> false : memberActor;
        }

        public String spotId() {
            return spotId;
        }

        public String actorId() {
            return actorId;
        }

        public boolean sharedSpotGate() {
            return sharedSpotGate;
        }

        public boolean yieldAllowed() {
            return yieldAllowed;
        }

        public Predicate<String> memberActor() {
            return memberActor;
        }

        public boolean relocationReadyAllowed() {
            return relocationReadyAllowed;
        }

        public boolean relocationReadyDeferred() {
            return relocationReadyDeferred.get();
        }

        public boolean tryDeferRelocationReady() {
            return relocationReadyDeferred.compareAndSet(false, true);
        }
    }
}
