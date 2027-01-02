package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.execution.ZLinkDiscardedExecutionException;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.Admission;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.Attempt;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.State;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.StoreNews;
import systems.zlink.framework.runtime.internal.locations.ZLinkIsolationScanOutdatedException;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationTimeRules;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectAbortResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectServerDescriptorPublisher.UnconfirmedPublicationException;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimStoreChanged;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseGenerationExhausted;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPendingObjectCreation;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreFormatResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreNewsMesh;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreObserver;
import systems.zlink.framework.runtime.internal.locations.ZLinkUnconfirmedReservationTracker;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Keeps the owner lease of this host and carries out what {@link ZLinkExecutionRight} decides. This
 * class feeds that part with events and never judges a deadline or a lease itself.
 */
public final class ZLinkLocationRuntime implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(ZLinkLocationRuntime.class.getName());

    private final ZLinkRegisteredLocationStores stores;
    // Taken anew when the Store was replaced or went back, so no Store sees an OwnerId twice.
    private volatile String ownerId;
    // Every OwnerId of this process. A descriptor that names one of them is not another host.
    private final Set<String> ownOwnerIds = ConcurrentHashMap.newKeySet();
    private List<Map<String, String>> metricScopes = List.of();

    public void metricScopes(List<Map<String, String>> scopes) {
        metricScopes = List.copyOf(scopes);
    }

    private void recordLeaseLateness(Duration lateness) {
        for (var tags : metricScopes)
            ZLinkRuntimeMetrics.record(
                    ZLinkRuntimeMetrics.Metric.LOCATION_OWNER_LEASE_RENEW_LATENESS.metricName(),
                    lateness,
                    tags);
    }

    private void recordLeaseFailure() {
        for (var tags : metricScopes)
            ZLinkRuntimeMetrics.increment(
                    ZLinkRuntimeMetrics.Metric.LOCATION_OWNER_LEASE_RENEW_FAILURES.metricName(),
                    tags);
    }

    private final Duration ownerLeaseTtl;
    private final Duration heartbeatInterval;
    private final Duration ownerLeaseRenewTimeout;
    private final boolean hostsObjects;
    private final ZLinkElapsedTime clock;
    private final ZLinkExecutionRight right;
    final ScheduledExecutorService heartbeatExecutor;
    final LongSupplier monotonicNow;
    private final ExecutorService stateLaneExecutor;
    private final ExecutorService renewalCompletionExecutor;
    final ZLinkStateLane stateLane;
    private final AtomicBoolean closed = new AtomicBoolean();
    private ScheduledFuture<?> heartbeatTask;
    // Fires when the clock alone can change the decision, so a host without turns also discards.
    private ScheduledFuture<?> judgmentTask;
    private long followedTerm;
    private long probedConfirmation = ZLinkExecutionRight.NO_CONFIRMATION;
    private volatile boolean pausedSinceOpen;
    private boolean lastNotifiedOwnerAdmissionOpen;
    private final ZLinkStateLane ownerAdmissionNotificationLane = new ZLinkStateLane();
    private final CopyOnWriteArrayList<Consumer<Boolean>> ownerAdmissionListeners =
            new CopyOnWriteArrayList<>();
    // Changed on the state lane only. settleEndedCreation looks up one key from any thread.
    private final Map<Object, Execution> executions = new ConcurrentHashMap<>();

    // Ready publication and execution disposal can overlap. Each entry completes as soon as the
    // preceding generation is detached from local registration (never waiting for app callbacks).
    private final Map<String, CompletableFuture<Void>> localGenerations = new ConcurrentHashMap<>();

    private void trackLocalGeneration(String key, CompletableFuture<Void> work) {
        // Classify disposal at its source. Host stop completes the row directly and never
        // passes through this callback, even if the application reports ShuttingDown too.
        CompletableFuture<Void> terminal =
                work.handle(
                        (ignored, failure) -> {
                            if (failure != null)
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "The preceding local generation has not been released.",
                                        unwrap(failure));
                            return null;
                        });
        var row =
                localGenerations.compute(
                        key,
                        (id, prior) ->
                                prior == null
                                        ? terminal
                                        : CompletableFuture.allOf(prior, terminal));
        row.whenComplete((ignored, failure) -> localGenerations.remove(key, row));
    }

    private void stopLocalWaiters() {
        right.stopWaiters();
        localGenerations.values().forEach(row -> row.completeExceptionally(ownerStopped()));
    }

    private void failPendingDeadlineCompletions() {
        var failure = runtimeClosed();
        for (CompletableFuture<?> completion : List.copyOf(pendingDeadlineCompletions)) {
            if (pendingDeadlineCompletions.remove(completion)) {
                completion.completeExceptionally(failure);
            }
        }
    }

    int pendingDeadlineCompletionCount() {
        return pendingDeadlineCompletions.size();
    }

    private final Set<Creation> creations = ConcurrentHashMap.newKeySet();
    private final Set<CompletableFuture<?>> pendingDeadlineCompletions =
            ConcurrentHashMap.newKeySet();

    // Reservations of ended creations, until a renewal has removed them from the Store.
    private final Set<ZLinkObjectReservation> endedReservations = ConcurrentHashMap.newKeySet();
    private final Set<UnconfirmedReservation> unconfirmedReservations =
            ConcurrentHashMap.newKeySet();
    private final List<ZLinkStoreNewsMesh> meshes = new CopyOnWriteArrayList<>();
    // Object hosts of the MeshNames this host lists itself, by MeshName.
    private final Map<String, Boolean> listedObjectHosts = new HashMap<>();
    private volatile CompletableFuture<Void> objectHostScan =
            CompletableFuture.completedFuture(null);
    private Set<String> isolatedAuthorities = Set.of();
    private volatile CompletableFuture<Void> isolationCleanup =
            CompletableFuture.completedFuture(null);
    private volatile StartupLifecycle startupLifecycle;
    private RoutingId nodeRid;
    private volatile boolean started;
    private String lastError;
    private Runnable storeHealthSignal;
    private Instant ownerLeaseRenewedAt;
    // The Store this start joined. Only a start that remembers none may create the Store ID.
    private volatile ZLinkStoreId storeId;
    private volatile long storeJoinEpoch;
    // A renewal claims a waiting retry. Both waiting and running retries remain cancellable.
    private final ConcurrentHashMap<CommittedCleanup, Boolean> pendingCleanup =
            new ConcurrentHashMap<>();
    // The token that the next renewal names. Admission is decided by the lease state.
    private volatile ZLinkLocationOwnerToken ownerToken;
    private volatile ZLinkLocationOwnerToken replacedOwnerToken;
    private long ownerLeaseOperationStartedNanos;
    private boolean publishesDescriptors;
    private Function<Boolean, CompletionStage<Void>> ownerLeaseRecoveryListener;
    private Consumer<ZLinkLocationOwnerToken> ownerLeaseEndedListener = ended -> {};
    private Runnable storeReplacedListener = () -> {};
    RecoveryPublication ownerLeaseRecoveryOperation;

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    /**
     * @param hostsObjects whether this host can create objects (Location runtime §5.1 rule 3)
     */
    public ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            ZLinkLocationOptions options,
            boolean hostsObjects) {
        this(
                stores,
                newOwnerId(),
                options.ownerLeaseTtl(),
                options.ownerLeaseRenewInterval(),
                options.ownerLeaseRenewTimeout(),
                ZLinkLocationTimeRules.isolationTimeout(options),
                hostsObjects,
                ZLinkElapsedTime.SYSTEM,
                newHeartbeatExecutor(),
                null);
    }

    ZLinkLocationRuntime(
            ZLinkLocationRepository store, Duration ownerLeaseTtl, Duration heartbeatInterval) {
        this(
                ZLinkRegisteredLocationStores.fromUnified(store),
                newOwnerId(),
                ownerLeaseTtl,
                heartbeatInterval);
    }

    ZLinkLocationRuntime(
            ZLinkLocationRepository store,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval) {
        this(
                ZLinkRegisteredLocationStores.fromUnified(store),
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval);
    }

    public ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval) {
        this(stores, newOwnerId(), ownerLeaseTtl, heartbeatInterval);
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                new ZLinkLocationOptions().ownerLeaseRenewTimeout());
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                System::nanoTime,
                newHeartbeatExecutor());
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            LongSupplier monotonicNow,
            ScheduledExecutorService heartbeatExecutor) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                requirePositive(ownerLeaseTtl, "ownerLeaseTtl")
                        .plus(ZLinkServiceRuntimeRules.OWNER_ISOLATION_BEYOND_LEASE_TTL),
                true,
                ZLinkElapsedTime.of(monotonicNow),
                heartbeatExecutor,
                null);
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            LongSupplier monotonicNow,
            ScheduledExecutorService heartbeatExecutor,
            ZLinkStateLane stateLane) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                requirePositive(ownerLeaseTtl, "ownerLeaseTtl")
                        .plus(ZLinkServiceRuntimeRules.OWNER_ISOLATION_BEYOND_LEASE_TTL),
                true,
                ZLinkElapsedTime.of(monotonicNow),
                heartbeatExecutor,
                stateLane);
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerIsolationTimeout,
            boolean hostsObjects,
            ZLinkElapsedTime clock,
            ScheduledExecutorService heartbeatExecutor,
            ZLinkStateLane stateLane) {
        this.stores = Objects.requireNonNull(stores, "stores");
        this.ownerId = requireText(ownerId, "ownerId");
        ownOwnerIds.add(ownerId);
        this.ownerLeaseTtl = requirePositive(ownerLeaseTtl, "ownerLeaseTtl");
        this.heartbeatInterval = requirePositive(heartbeatInterval, "heartbeatInterval");
        this.ownerLeaseRenewTimeout =
                requirePositive(ownerLeaseRenewTimeout, "ownerLeaseRenewTimeout");
        this.hostsObjects = hostsObjects;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.monotonicNow = clock::monotonicNanos;
        this.heartbeatExecutor = Objects.requireNonNull(heartbeatExecutor, "heartbeatExecutor");
        this.right =
                new ZLinkExecutionRight(
                        clock,
                        heartbeatInterval,
                        ownerLeaseRenewTimeout,
                        requirePositive(ownerIsolationTimeout, "ownerIsolationTimeout"),
                        hostsObjects,
                        this::followRight);
        if (stateLane == null) {
            this.stateLaneExecutor = newStateLaneExecutor();
            this.renewalCompletionExecutor = newRenewalCompletionExecutor();
            this.stateLane = new ZLinkStateLane(this.stateLaneExecutor);
        } else {
            this.stateLaneExecutor = null;
            this.renewalCompletionExecutor = null;
            this.stateLane = stateLane;
        }
    }

    /** The longest wait for one lease write, which also bounds a read of a stored result (§7). */
    public Duration ownerLeaseRenewTimeout() {
        return ownerLeaseRenewTimeout;
    }

    private static String newOwnerId() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private static ScheduledExecutorService newHeartbeatExecutor() {
        return Executors.newSingleThreadScheduledExecutor(
                task -> {
                    Thread thread = new Thread(task, "zlink-location-owner-lease");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static ExecutorService newStateLaneExecutor() {
        return Executors.newSingleThreadExecutor(
                task -> {
                    Thread thread = new Thread(task, "zlink-location-state-lane");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static ExecutorService newRenewalCompletionExecutor() {
        return Executors.newSingleThreadExecutor(
                task -> {
                    Thread thread = new Thread(task, "zlink-location-renewal-completion");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private <T> CompletionStage<T> runRenewalInStateLane(Supplier<T> work) {
        return renewalCompletionExecutor == null
                ? stateLane.runAsync(work)
                : stateLane.runAsync(work, renewalCompletionExecutor);
    }

    private <T> CompletionStage<T> composeRenewal(
            CompletionStage<Supplier<CompletionStage<T>>> stage) {
        return renewalCompletionExecutor == null
                ? stage.thenCompose(Supplier::get)
                : stage.thenComposeAsync(Supplier::get, renewalCompletionExecutor);
    }

    private <T> CompletionStage<T> runLeaseWork(
            CompletionStage<Supplier<CompletionStage<T>>> stage) {
        return renewalCompletionExecutor == null
                ? stage.thenCompose(Supplier::get)
                : stage.thenComposeAsync(
                        Supplier::get, ZLinkExecutionSubmission.infrastructureExecutor());
    }

    /**
     * The decision changed on the thread of an event or of a turn. That may be a transport or an
     * object queue, so the work goes to a turn of the lane, which reads the decision again. A
     * change inside a turn is followed by the next turn.
     */
    private void followRight() {
        stateLane.tryPost(
                () -> {
                    followRightCore();
                    return CompletableFuture.completedFuture(null);
                });
    }

    /** Carries out the current decision. Running it again for the same decision changes nothing. */
    private void followRightCore() {
        var decision = right.decision();
        if (started) {
            if (decision.term() != followedTerm) {
                followedTerm = decision.term();
                cancelCommittedCleanup();
                creations.forEach(Creation::endIfLost);
            }
            discardLostCore();
        }
        publishOwnerAdmissionStateCore();
        if (decision.state() == State.OPEN && pausedSinceOpen) {
            pausedSinceOpen = false;
            List.copyOf(executions.values()).forEach(Execution::resumeCore);
        }
        scheduleJudgmentCore(decision.validUntil());
        confirmAfterStallCore();
    }

    private void scheduleJudgmentCore(ZLinkElapsedTime.Point validUntil) {
        cancel(judgmentTask);
        judgmentTask = null;
        if (!started || validUntil == null) return;
        judgmentTask =
                heartbeatExecutor.schedule(
                        this::followRight,
                        clock.timeUntil(validUntil).toNanos(),
                        TimeUnit.NANOSECONDS);
    }

    /** Rule 4 waits for a renewal and for probes that started after the host noticed the stall. */
    private void confirmAfterStallCore() {
        var confirmation = right.confirmation().orElse(null);
        if (!started || confirmation == null) return;
        // A renewal that is still running schedules the next one when it ends.
        if (confirmation.renewalNeeded() && heartbeatTask != null) {
            cancel(heartbeatTask);
            heartbeatTask = null;
            startHeartbeatCore();
        }
        if (confirmation.number() == probedConfirmation) return;
        probedConfirmation = confirmation.number();
        meshes.forEach(ZLinkStoreNewsMesh::probeUnansweredContacts);
    }

    /**
     * Discards every object of an ended right (§5.1). An object that is moved, relocated or closed
     * right now, and a member of such a Spot, stays with that lifecycle; each renewal looks again.
     */
    private void discardLostCore() {
        List<Execution> lost =
                executions.values().stream().filter(Execution::lost).distinct().toList();
        lost.forEach(Execution::ensureLocalDetached);
        lost.stream()
                .filter(Execution::settled)
                .filter(
                        execution -> {
                            String parentKey = execution.parent.get();
                            Execution parent = parentKey == null ? null : executions.get(parentKey);
                            return parent == null || parent.discarded() || parent.settled();
                        })
                .forEach(Execution::discardCore);
    }

    /** Lets this mesh carry Store times and probes for the execution right (§5.1). */
    public void exchangeStoreNews(ZLinkStoreNewsMesh mesh) {
        meshes.add(Objects.requireNonNull(mesh, "mesh"));
        mesh.exchangeStoreNews(right);
    }

    public boolean isHostShutdownStopReached() {
        var lc = startupLifecycle;
        if (lc == null) return false;
        Long deadline = lc.stopDeadline().getNow(null);
        return deadline != null && deadline - monotonicNow.getAsLong() <= 0L;
    }

    public ZLinkStoreCancellation shutdownStopCancellation() {
        return this::isHostShutdownStopReached;
    }

    /**
     * The creation of one object. §5.1: when the right it started under ends, the creation ends at
     * once with {@code UNAVAILABLE}. A factory or callback that already runs may finish, but it can
     * neither write Ready nor open the queue, and a later lease does not continue it.
     */
    public final class Creation {
        private final long term;
        private final CompletableFuture<Void> lost = new CompletableFuture<>();
        private final CompletableFuture<Void> finalWriteLost = new CompletableFuture<>();
        private final AtomicBoolean placementRefreshAvailable = new AtomicBoolean(true);
        // Guarded by this creation.
        private boolean finalWriteEntered;
        private volatile ZLinkObjectReservation reservation;
        private volatile boolean dispatched;
        private volatile boolean ended;

        private Creation(long term) {
            this.term = term;
        }

        /** Only a local target creates the object under this host's term (section 5.1). */
        public CompletionStage<Void> awaitDispatch(boolean local, long deadline) {
            if (!local) {
                return creations.remove(this)
                        ? CompletableFuture.completedFuture(null)
                        : CompletableFuture.failedFuture(rightLost());
            }
            return awaitOpen(deadline).thenRun(() -> dispatched = true);
        }

        /** A placement exclusion returns the choice to the original host. */
        public synchronized void resumeSelection(CompletableFuture<?> caller) {
            requireLiveCaller(caller);
            dispatched = false;
            creations.add(this);
            endIfLost();
            if (ended) throw rightLost();
        }

        private void requireLiveCaller(CompletableFuture<?> caller) {
            if (ended) throw rightLost();
            if (caller.isDone() || lost.isDone())
                throw new CancellationException("Creation has ended");
        }

        /** Whether this accepted creation has ended, including a caller cancellation. */
        public boolean isEnded() {
            return ended || lost.isDone();
        }

        /** Placement starts new work on this host even when the next target is remote (§5). */
        public static CompletionStage<Void> beforePlacement(
                Creation creation, CompletableFuture<?> caller, long deadline) {
            var open =
                    creation == null
                            ? CompletableFuture.<Void>completedFuture(null)
                            : creation.awaitOpen(deadline);
            return open.thenRun(
                    () -> {
                        if (creation != null) creation.requireLiveCaller(caller);
                        if (System.currentTimeMillis() >= deadline)
                            throw ZLinkObjectCreationDeadline.exceeded(null);
                    });
        }

        /**
         * The requester observes term loss while selecting a target and waiting for admission. Once
         * dispatched, the target observes the term and the requester settles its reply (section 7).
         */
        public <T> CompletionStage<T> untilDispatch(CompletionStage<T> submission) {
            return track(submission, true);
        }

        /** The result of the creation, or the loss of the right if that comes first. */
        public <T> CompletionStage<T> untilLost(CompletionStage<T> creation) {
            return track(creation, false);
        }

        private <T> CompletionStage<T> track(CompletionStage<T> creation, boolean requester) {
            // The object, if there is one, is tracked as an execution once its creation ended.
            var step = stepUntilLost(creation, requester).toCompletableFuture();
            var result = step.whenComplete((value, failure) -> tracked());
            result.whenComplete(
                    (ignored, failure) -> {
                        if (result.isCancelled()) {
                            if (requester && dispatched) {
                                tracked();
                                creation.toCompletableFuture().cancel(false);
                                return;
                            }
                            lost.cancel(false);
                            tracked();
                            creation.toCompletableFuture().cancel(false);
                        }
                    });
            return result;
        }

        /** Holds this accepted creation until its owner term opens or its operation ends. */
        public CompletionStage<Void> awaitOpen(long deadlineUnixMs) {
            var waiting = right.waitForOpen(term, deadlineUnixMs);
            var result = new CompletableFuture<Void>();
            result.whenComplete(
                    (ignored, failure) -> {
                        if (result.isCancelled()) waiting.cancel(false);
                    });
            waiting.whenComplete(
                    (status, failure) -> {
                        if (failure != null) {
                            result.completeExceptionally(unwrap(failure));
                        } else if (status == ZLinkExecutionRight.WaitResult.OPEN) {
                            result.complete(null);
                        } else if (status == ZLinkExecutionRight.WaitResult.STOPPED) {
                            result.completeExceptionally(ownerStopped());
                        } else {
                            result.completeExceptionally(rightLost());
                        }
                    });
            return stepUntilLost(result);
        }

        /** One step of the creation, which it does not wait for either once the right ended. */
        public <T> CompletionStage<T> stepUntilLost(CompletionStage<T> step) {
            return stepUntilLost(step, false);
        }

        private <T> CompletionStage<T> stepUntilLost(CompletionStage<T> step, boolean requester) {
            var result = new CompletableFuture<T>();
            result.whenComplete(
                    (ignored, failure) -> {
                        if (result.isCancelled()) step.toCompletableFuture().cancel(false);
                    });
            lost.whenComplete(
                    (ignored, failure) -> {
                        if (!requester || !dispatched) result.completeExceptionally(failure);
                    });
            step.whenComplete(
                    (value, failure) -> {
                        if (failure == null) result.complete(value);
                        else result.completeExceptionally(unwrap(failure));
                    });
            return result;
        }

        /** Keep a local slot from Ready submission through registration or rejection. */
        public <T> CompletionStage<T> publishSpot(
                ZLinkObjectReservation held, Supplier<CompletionStage<T>> publish) {
            var done = new CompletableFuture<Void>();
            trackLocalGeneration(held.authorityKey(), done);
            return systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromStageSupplier(
                            publish)
                    .whenComplete((ignored, failure) -> done.complete(null));
        }

        /** Per-creation MeshNode §5.2 discovery refresh budget (at most one refresh). */
        public AtomicBoolean placementRefreshBudget() {
            return placementRefreshAvailable;
        }

        /** Host relocation §14: true once the host shutdown stop deadline has been reached. */
        public boolean isHostShutdownStopReached() {
            return ZLinkLocationRuntime.this.isHostShutdownStopReached();
        }

        /**
         * Any preceding local generation that has not yet detached delays this reservation. Check
         * the owner's term before taking a place and re-read the Store after it is released
         * (Location runtime §5.1). Returns null when no local work precedes this generation.
         */
        public CompletionStage<Void> precedingLocalGeneration(
                ZLinkObjectReservation held, long deadlineUnixMs) {
            var previous = localGenerations.get(held.authorityKey());
            if (previous == null || previous.isDone()) return null;
            return awaitOpen(deadlineUnixMs)
                    .thenCompose(ignored -> awaitLocalRelease(previous, deadlineUnixMs))
                    .thenCompose(ignored -> awaitOpen(deadlineUnixMs));
        }

        private CompletionStage<Void> awaitLocalRelease(
                CompletableFuture<Void> previous, long deadlineUnixMs) {
            // A per-attempt signal races the release. Once either completes, anyOf detaches
            // from its other inputs, including a cleanup that may never complete.
            var endedWait = new CompletableFuture<Void>();
            var release = CompletableFuture.anyOf(previous, endedWait);
            var waiting = new CompletableFuture<Void>();
            if (deadlineUnixMs != Long.MAX_VALUE)
                ZLinkExecutionSubmission.scheduleAt(
                        Instant.ofEpochMilli(deadlineUnixMs),
                        endedWait,
                        () ->
                                endedWait.completeExceptionally(
                                        ZLinkObjectCreationDeadline.exceeded(null)));
            release.whenCompleteAsync(
                    (ignored, failure) -> {
                        if (failure != null) waiting.completeExceptionally(unwrap(failure));
                        else if (System.currentTimeMillis() >= deadlineUnixMs)
                            waiting.completeExceptionally(
                                    ZLinkObjectCreationDeadline.exceeded(null));
                        else waiting.complete(null);
                    },
                    ZLinkExecutionSubmission.infrastructureExecutor());
            var step = stepUntilLost(waiting);
            step.whenComplete((ignored, failure) -> endedWait.cancel(false));
            return step;
        }

        /** Names the reservation that this host removes if the right ends first. */
        public void reservedAs(ZLinkObjectReservation value) {
            synchronized (this) {
                reservation = Objects.requireNonNull(value, "reservation");
                if (ended) endedReservations.add(value);
            }
        }

        /** The object is tracked as an execution from here on, so a loss discards it instead. */
        public synchronized void tracked() {
            creations.remove(this);
        }

        /**
         * Returns whether this creation still holds its execution right under {@code reservedFor}.
         */
        public boolean isHeld(ZLinkLocationOwnerToken reservedFor) {
            return right.check(term) != Admission.DISCARDED && right.holdsLease(reservedFor);
        }

        /** Asked before Ready is written and before the queue opens. */
        public void requireHeld(ZLinkLocationOwnerToken reservedFor) {
            if (isHeld(reservedFor)) return;
            // The lease can have ended before this creation started, so its loss is noticed here.
            // The Store refuses the ended lease, and a renewal removes the record instead.
            abandonUnconfirmedReady();
            throw rightLost();
        }

        /**
         * Aborts a held reservation before any target submission has been sent. If the abort itself
         * is unanswered, records the reservation for later cleanup and still fails with {@code
         * cause}.
         */
        public static <T> CompletionStage<T> abortBeforeSubmission(
                Creation creation,
                ZLinkLocationRepository store,
                ZLinkObjectReservation held,
                Throwable cause) {
            if (creation != null) creation.tracked();
            return systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromStageSupplier(
                            () -> store.abort(held, () -> false))
                    .handle(
                            (ignored, unanswered) -> {
                                if (creation != null) {
                                    if (unanswered != null) creation.retryAbort(held);
                                    else creation.clearEndedReservation(held);
                                }
                                return cause;
                            })
                    .thenCompose(CompletableFuture::failedFuture);
        }

        private void retryAbort(ZLinkObjectReservation held) {
            endedReservations.add(held);
        }

        private void clearEndedReservation(ZLinkObjectReservation held) {
            endedReservations.remove(held);
        }

        /**
         * Marks that this creation is about to submit its final-result write (Commit, Reject, or
         * Failed). Once entered, losing the execution right wakes settlement via {@link
         * #lostSignal()} instead of failing {@link #untilLost} with {@code UNAVAILABLE}, so the
         * target suppresses its reply when the final write remains unconfirmed (§7).
         */
        public boolean enterFinalWrite() {
            synchronized (this) {
                if (ended || right.check(term) == Admission.DISCARDED) {
                    return false;
                }
                finalWriteEntered = true;
                return true;
            }
        }

        /** Completes when this creation loses its execution right (even after final write). */
        public CompletionStage<Void> lostSignal() {
            return finalWriteLost;
        }

        /**
         * Records the reservation for renewal cleanup when confirming Ready is abandoned and the
         * object is discarded (§7, §10). Must not be called on transient lost responses while
         * settlement is still confirming Ready.
         */
        public void abandonUnconfirmedReady() {
            ZLinkObjectReservation reserved = reservation;
            if (reserved != null) endedReservations.add(reserved);
        }

        private void endIfLost() {
            boolean notifyLost;
            synchronized (this) {
                if (right.check(term) != Admission.DISCARDED || !creations.remove(this)) return;
                ended = true;
                ZLinkObjectReservation reserved = reservation;
                if (reserved != null) endedReservations.add(reserved);
                notifyLost = !finalWriteEntered;
            }
            ZLinkExecutionSubmission.infrastructureExecutor()
                    .execute(
                            () -> {
                                if (notifyLost) lost.completeExceptionally(rightLost());
                                finalWriteLost.complete(null);
                            });
        }
    }

    int pendingCreations() {
        return creations.size();
    }

    public Long lastReopenedNanos() {
        return right.lastReopenedNanos();
    }

    public Instant lastReopenedAt() {
        return right.lastReopenedAt();
    }

    ZLinkExecutionRight executionRight() {
        return right;
    }

    CompletionStage<Void> discardAfterFenceForTest(String key, Runnable afterFence) {
        return Objects.requireNonNull(executions.get(key), "execution").discardCore(afterFence);
    }

    int localWaiterCount(String key) {
        var row = localGenerations.get(key);
        return row == null ? 0 : Math.max(0, row.getNumberOfDependents() - 1);
    }

    boolean hasLocalWaiter(String key) {
        return localWaiterCount(key) != 0;
    }

    int localGenerationCount() {
        return localGenerations.size();
    }

    /** Admission is checked here as well: a closed host starts no creation (§5). */
    public Creation startCreation() {
        ensureOwnerAdmissionOpen();
        var creation = new Creation(right.decision().term());
        creations.add(creation);
        // The term may have ended before the creation became visible to the lane.
        creation.endIfLost();
        return creation;
    }

    private static ZLinkFrameworkException ownerStopped() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Owner admission is closed");
    }

    private static ZLinkFrameworkException runtimeClosed() {
        return systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Location runtime is closed.");
    }

    /** Failure raised when the owner lease that created an object ended before registration. */
    public static ZLinkFrameworkException rightLost() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                "The owner lease under which the object was created has ended.");
    }

    private Function<Set<String>, CompletionStage<Set<String>>> isolatedDiscard(
            CompletableFuture<Void> lifecycle,
            long epoch,
            Attempt attempt,
            ZLinkLocationOwnerToken expectedToken) {
        return isolated -> discardIsolated(isolated, lifecycle, epoch, attempt, expectedToken);
    }

    /**
     * Closes the admission of every isolated ID before the lease is written. Answers with the IDs
     * whose handler still runs or whose local cleanup has not ended: the lease is written without
     * their acknowledgment, which a later heartbeat adds (§3.5 item 3).
     */
    private CompletionStage<Set<String>> discardIsolated(
            Set<String> isolated,
            CompletableFuture<Void> lifecycle,
            long epoch,
            Attempt attempt,
            ZLinkLocationOwnerToken expectedToken) {
        return runRenewalInStateLane(
                () -> {
                    requireStoreJoinValidCore(lifecycle, epoch, deadlineOf(attempt));
                    if (!right.isCurrentAttempt(attempt)
                            || expectedToken != null && !expectedToken.equals(ownerToken))
                        throw new CancellationException("Owner lease attempt ended");
                    // This scan can be older than an object that became ready after the attempt
                    // started. The next scan is newer than all of them and decides.
                    boolean outdated = false;
                    for (var execution : executions.values()) {
                        if (execution.key == null
                                || !isolated.contains(execution.key)
                                || execution.readyAttempt < attempt.number()) continue;
                        execution.readyAttempt = attempt.number() - 1;
                        outdated = true;
                    }
                    if (outdated) throw new ZLinkIsolationScanOutdatedException();
                    var previous = isolatedAuthorities;
                    isolatedAuthorities =
                            isolated.isEmpty() ? Set.of() : new java.util.HashSet<>(isolated);
                    if (!previous.isEmpty()) {
                        for (Execution execution : List.copyOf(executions.values())) {
                            if (execution.key != null
                                    && previous.contains(execution.key)
                                    && !isolated.contains(execution.key)
                                    && execution.discarded()
                                    && execution.confirmed == null) {
                                executions.remove(execution, execution);
                                executions.remove(execution.key, execution);
                            }
                        }
                    }
                    var unfinished = new java.util.HashSet<String>();
                    for (var execution : List.copyOf(executions.values())) {
                        if (execution.key == null || !isolated.contains(execution.key)) continue;
                        // Only the isolation repository may release this raw version.
                        // Normal incarnation cleanup requires a readable authority.
                        execution.confirmed = null;
                        // A failed cleanup is repeated here by the next heartbeat.
                        var disposal = execution.discardIsolatedCore();
                        if (!disposal.isDone() || disposal.isCompletedExceptionally())
                            unfinished.add(execution.key);
                    }
                    return Set.copyOf(unfinished);
                });
    }

    /** Runs one incarnation under the right this host had when the incarnation was created. */
    public final class Execution
            implements AutoCloseable,
                    ZLinkSpotCloseCallAccess.ExecutionPolicy,
                    ZLinkExecutionAvailability {
        private final long term = right.decision().term();
        // An Entry Spot belongs to the host, not to an authority record: it pauses with the host
        // and runs again under the next lease.
        private final boolean hostOwned;
        private final BooleanSupplier steady;
        private final BooleanSupplier relocating;
        private final Function<Consumer<Throwable>, CompletionStage<Void>> cleanup;
        // A non-null attempt fences this incarnation permanently, including between failed
        // attempts.
        private volatile CompletableFuture<Void> localCompletion;
        // Registered once when this incarnation loses its right or starts disposal, and completed
        // once when it is detached or finishes its own lifecycle.
        private CompletableFuture<Void> localDetached;
        private final Supplier<String> authorityKey;
        private volatile String key;
        private volatile boolean tracked;
        private long readyAttempt;
        private Supplier<String> parent;
        // The authority that names this incarnation. Null means there is no record to clean up: an
        // Entry Spot, a closed object, or a record that isolation owns.
        private volatile ZLinkAuthoritySnapshot confirmed;
        private CompletionStage<Void> operation;
        private volatile Runnable resume;

        private Execution(
                boolean hostOwned,
                Supplier<String> authorityKey,
                BooleanSupplier steady,
                BooleanSupplier relocating,
                Supplier<String> parent,
                Function<Consumer<Throwable>, CompletionStage<Void>> cleanup) {
            this.hostOwned = hostOwned;
            this.authorityKey = authorityKey;
            this.steady = steady;
            this.relocating = relocating;
            this.parent = parent;
            this.cleanup = cleanup;
        }

        /** Tracks an execution that has no authority record of its own, such as an Entry Spot. */
        public CompletionStage<Void> ready() {
            return ready(null);
        }

        /**
         * Tracks this object with the authority that this host committed for it. If the right ended
         * while the object was created, the object is discarded here and its queue never opens; the
         * record that was already written is then cleaned up like that of any discarded object.
         */
        public CompletionStage<Void> ready(ZLinkAuthoritySnapshot committed) {
            String registeredKey = authorityKey.get();
            if (registeredKey != null) Objects.requireNonNull(committed, "committed");
            return stateLane.runAsync(
                    () -> {
                        boolean lost = discarded() || admission() == Admission.DISCARDED;
                        executions.remove(trackingKey(), this);
                        key = registeredKey;
                        readyAttempt = right.startedAttempt();
                        if (key != null && isolatedAuthorities.contains(key)) {
                            discardCore();
                            check(true);
                        }
                        confirmed = key == null ? null : committed;
                        tracked = true;
                        trackCore();
                        if (lost) {
                            discardCore();
                            throw rightLost();
                        }
                        return null;
                    });
        }

        private Object trackingKey() {
            return key == null ? this : key;
        }

        private Admission admission() {
            if (!hostOwned) return right.check(term);
            return right.decision().state() == State.OPEN ? Admission.ALLOWED : Admission.PAUSED;
        }

        @Override
        public boolean paused() {
            if (!started || discarded() || !closed()) return false;
            pausedSinceOpen = true;
            // An opening before the line above did not see this object, so look once more.
            return closed();
        }

        /** A relocation settles first; until then its object neither runs nor ends (§9). */
        private boolean closed() {
            return closed(admission());
        }

        private boolean closed(Admission admission) {
            return admission == Admission.PAUSED
                    || admission == Admission.DISCARDED && relocating.getAsBoolean();
        }

        @Override
        public void onResume(Runnable action) {
            resume = action;
        }

        private void resumeCore() {
            Runnable action = resume;
            if (action != null) action.run();
        }

        @Override
        public void check(boolean application) {
            evaluate(application, false, false);
        }

        @Override
        public void checkStarted(boolean application) {
            evaluate(application, true, false);
        }

        @Override
        public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
            return evaluate(application, false, true);
        }

        private ZLinkSpotCloseCallAccess.StartOutcome evaluate(
                boolean application, boolean allowClosed, boolean holdClosed) {
            Admission admission = admission();
            if (admission == Admission.ALLOWED && started && !discarded())
                return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            if (!started) {
                if (!application && !discarded())
                    return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
                throw systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Location runtime is stopped.");
            }
            if (application && lostAndSettled()) discard();
            var disposal = localCompletion;
            if (disposal != null) {
                if (application) throw incarnationLost();
                throw new ZLinkDiscardedExecutionException(disposal);
            }
            if (!application) return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            // An object that is still created or moved is not recorded here: that flow ends it.
            if (admission == Admission.DISCARDED && !relocating.getAsBoolean())
                throw incarnationLost();
            if (closed(admission)) {
                if (allowClosed) return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
                if (holdClosed) {
                    pausedSinceOpen = true;
                    return ZLinkSpotCloseCallAccess.StartOutcome.PAUSED;
                }
            }
            throw ownerLeaseAdmissionClosed();
        }

        private RuntimeException incarnationLost() {
            return systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    "The resolved owner no longer owns this incarnation.");
        }

        /** The object is Ready: the Store commit of its authority is recorded here. */
        public boolean authorityConfirmed() {
            return confirmed != null;
        }

        private boolean lost() {
            return tracked && !discarded() && admission() == Admission.DISCARDED;
        }

        private boolean lostAndSettled() {
            return lost() && settled();
        }

        private synchronized void ensureLocalDetached() {
            if (localDetached != null) return;
            var snapshot = confirmed;
            if (snapshot == null || key == null || snapshot.allocation() == null) return;
            var detached = new CompletableFuture<Void>();
            localDetached = detached;
            trackLocalGeneration(key, detached);
        }

        @Override
        public void lifecycleSettled() {
            if (!started || discarded() || admission() != Admission.DISCARDED) return;
            tryOnStateLane(
                    () -> {
                        if (started) discardLostCore();
                    });
        }

        /** Not being created, moved, relocated or closed by its own lifecycle. */
        private boolean settled() {
            return steady.getAsBoolean() && !relocating.getAsBoolean();
        }

        /** Definitive stale/fence results and the loss of the right share this terminal path. */
        public void discard() {
            discardCore();
        }

        public CompletionStage<Void> discardAsync() {
            return discardCore();
        }

        private CompletionStage<Void> discardCore() {
            return discardCore(null);
        }

        private CompletionStage<Void> discardCore(Runnable afterFence) {
            // After stop or close, host shutdown owns the remaining object cleanup; check() keeps
            // answering SHUTTING_DOWN and the cleanup record stays untouched.
            var attempt = new CompletableFuture<Void>();
            var start = beginDiscard(attempt, false);
            if (start.existing() != null) return start.existing();
            if (afterFence != null) afterFence.run();
            String parentKey = parent.get();
            parent = () -> parentKey;
            tryOnStateLane(this::recordDiscardCore);
            resumeCore();
            return runLocalCleanup(attempt, start.detached());
        }

        /** The Store cleanup of an ended object continues from {@link #executions}. */
        private void recordDiscardCore() {
            trackCore();
        }

        /**
         * An object is listed under its key, also after its discard: until its record is cleaned
         * up, {@link #settleEndedCreation} finds it there. Only a running incarnation of the same
         * ID takes that place, and the ended one is then listed under itself.
         */
        private void trackCore() {
            Execution holder = executions.get(trackingKey());
            if (holder == this) return;
            if (holder != null && discarded() && !holder.discarded()) {
                executions.put(this, this);
                return;
            }
            executions.put(trackingKey(), this);
            if (holder != null) executions.put(holder, holder);
        }

        private boolean tryOnStateLane(Runnable work) {
            if (stateLane.isOnLane()) {
                work.run();
                return true;
            }
            return stateLane.tryPost(
                    () -> {
                        work.run();
                        return CompletableFuture.completedFuture(null);
                    });
        }

        /** Set before the local cleanup starts. */
        public boolean discarded() {
            return localCompletion != null;
        }

        private CompletableFuture<Void> discardIsolatedCore() {
            var previous = localCompletion;
            if (previous == null) return discardCore().toCompletableFuture();
            if (!previous.isCompletedExceptionally()) return previous;
            // Only a later isolation scan may repeat failed disposal. Admission stays closed.
            var attempt = new CompletableFuture<Void>();
            var start = beginDiscard(attempt, true);
            return start.existing() == null
                    ? runLocalCleanup(attempt, start.detached())
                    : start.existing();
        }

        /** Only the winning disposal installs work. Seeing discarded() also sees its row. */
        private synchronized DiscardStart beginDiscard(
                CompletableFuture<Void> attempt, boolean retry) {
            var active = localCompletion;
            if (active != null && !(retry && active.isCompletedExceptionally()))
                return new DiscardStart(active, null);
            if (!started && active == null)
                return new DiscardStart(CompletableFuture.completedFuture(null), null);
            CompletableFuture<Void> detached;
            if (!retry && localDetached != null) {
                detached = localDetached;
            } else {
                detached = new CompletableFuture<>();
                var snapshot = confirmed;
                if (snapshot != null && key != null && snapshot.allocation() != null) {
                    localDetached = detached;
                    trackLocalGeneration(key, detached);
                }
            }
            localCompletion = attempt;
            return new DiscardStart(null, detached);
        }

        private CompletableFuture<Void> runLocalCleanup(
                CompletableFuture<Void> attempt, CompletableFuture<Void> detached) {
            Consumer<Throwable> markDetached =
                    failure -> {
                        if (failure == null) detached.complete(null);
                        else detached.completeExceptionally(unwrap(failure));
                    };
            systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromStageSupplier(
                            () -> cleanup.apply(markDetached))
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    detached.complete(null);
                                    attempt.complete(null);
                                    return;
                                }
                                detached.completeExceptionally(unwrap(failure));
                                ZLinkTelemetryOwner.log(
                                        null,
                                        LOGGER,
                                        Level.WARNING,
                                        () ->
                                                "location.object_disposal_failed key="
                                                        + String.valueOf(key).replace("\0", "\\0"),
                                        unwrap(failure));
                                attempt.completeExceptionally(unwrap(failure));
                            });
            return attempt;
        }

        @Override
        public void close() {
            close(null);
        }

        public void close(Throwable failure) {
            if (!tryOnStateLane(() -> closeCore(failure))) {
                closeCore(failure);
            }
        }

        private void closeCore(Throwable failure) {
            if (discarded()) return;
            executions.remove(trackingKey(), this);
            confirmed = null;
            CompletableFuture<Void> detached = takePendingLocalDetached();
            if (detached != null) {
                if (failure == null) detached.complete(null);
                else detached.completeExceptionally(unwrap(failure));
            }
        }

        private synchronized CompletableFuture<Void> takePendingLocalDetached() {
            if (discarded()) return null;
            var detached = localDetached;
            localDetached = null;
            return detached;
        }
    }

    private record DiscardStart(
            CompletableFuture<Void> existing, CompletableFuture<Void> detached) {}

    /** An execution that belongs to the host itself, such as an Entry Spot. */
    public Execution execution(BooleanSupplier steady, Runnable cleanup) {
        return new Execution(
                true,
                () -> null,
                Objects.requireNonNull(steady),
                () -> false,
                () -> null,
                markDetached ->
                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromRunnable(
                                        cleanup)
                                .whenComplete((ignored, failure) -> markDetached.accept(failure)));
    }

    public Execution execution(
            String key, BooleanSupplier steady, Supplier<String> parent, Runnable cleanup) {
        return executionAsync(
                () -> key,
                steady,
                () -> false,
                parent,
                () ->
                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromRunnable(
                                cleanup));
    }

    /** {@code relocating} reports a relocation of this object that still runs on this host. */
    public Execution executionAsync(
            Supplier<String> authorityKey,
            BooleanSupplier steady,
            BooleanSupplier relocating,
            Supplier<String> parent,
            Supplier<CompletionStage<Void>> cleanup) {
        Objects.requireNonNull(cleanup);
        return executionAsyncWithDetach(
                authorityKey,
                steady,
                relocating,
                parent,
                markDetached ->
                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages
                                .fromStageSupplier(cleanup)
                                .whenComplete((ignored, failure) -> markDetached.accept(failure)));
    }

    /**
     * Same as {@link #executionAsync}, except {@code cleanup} receives a callback to signal as soon
     * as local registration is detached without waiting for running application callbacks (§5.1).
     */
    public Execution executionAsyncWithDetach(
            Supplier<String> authorityKey,
            BooleanSupplier steady,
            BooleanSupplier relocating,
            Supplier<String> parent,
            Function<Consumer<Throwable>, CompletionStage<Void>> cleanup) {
        return new Execution(
                false,
                Objects.requireNonNull(authorityKey),
                Objects.requireNonNull(steady),
                Objects.requireNonNull(relocating),
                Objects.requireNonNull(parent),
                Objects.requireNonNull(cleanup));
    }

    /**
     * Records the authority that a confirmed write of this host left in the Store, so that the
     * cleanup of a discarded object names the incarnation this host wrote last. The generations
     * reject another incarnation or an earlier owner. The payload is decoded only for a tracked
     * object.
     */
    public CompletionStage<Void> recordAuthorityWrite(
            String key, Supplier<ZLinkAuthoritySnapshot> write) {
        return stateLane.runAsync(
                () -> {
                    Execution execution = executions.get(key);
                    if (execution == null || execution.discarded()) return null;
                    ZLinkAuthoritySnapshot written = write.get();
                    ZLinkAuthoritySnapshot recorded = execution.confirmed;
                    if (recorded.objectGeneration() == written.objectGeneration()
                            && recorded.authorityOwnerGeneration()
                                    <= written.authorityOwnerGeneration())
                        execution.confirmed = written;
                    return null;
                });
    }

    /** The current OwnerId. A replaced Store changes it, so a caller must not remember it. */
    public String ownerId() {
        return ownerId;
    }

    public ZLinkLocationOwnerToken currentOwnerToken() {
        return inStateLane(
                () -> {
                    ensureOwnerAdmissionOpen();
                    return ownerToken;
                });
    }

    /** The lease a descriptor may name. It exists before admission opens (§5). */
    public ZLinkLocationOwnerToken descriptorPublicationOwnerToken() {
        return inStateLane(
                () -> {
                    if (!holdsLeaseCore()) throw ownerLeaseAdmissionClosed();
                    return ownerToken;
                });
    }

    /** Whether this host holds an owner lease, also while admission is still closed. */
    public boolean holdsOwnerLease() {
        return inStateLane(this::holdsLeaseCore);
    }

    /** This host's current owner token while it holds a lease, including before admission opens. */
    public Optional<ZLinkLocationOwnerToken> heldOwnerToken() {
        var current = ownerToken;
        return started && current != null && right.holdsLease(current)
                ? Optional.of(current)
                : Optional.empty();
    }

    /** Whether {@code owner} is this host's live lease, even while admission is closed (§5.1). */
    public boolean holdsOwnerLease(ZLinkLocationOwnerToken owner) {
        if (owner == null) return false;
        if (stateLane.isOnLane()) return holdsOwnerLeaseCore(owner);
        return inStateLane(() -> holdsOwnerLeaseCore(owner));
    }

    private boolean holdsOwnerLeaseCore(ZLinkLocationOwnerToken owner) {
        return started && ownerToken != null && right.holdsLease(owner);
    }

    private boolean holdsLeaseCore() {
        return started && ownerToken != null && right.holdsLease(ownerToken);
    }

    /**
     * The owner token a new Store change may carry. It is empty while admission is closed: accepted
     * work may still finish and clean up, but a closed host makes no new Store change (§5).
     */
    public Optional<ZLinkLocationOwnerToken> admittedOwnerToken() {
        return inStateLane(
                () -> isOwnerAdmissionOpen() ? Optional.of(ownerToken) : Optional.empty());
    }

    /**
     * The end of this lease as wall time, for the relocation source that waits for a receipt until
     * its lease ends (§9). A renewal moves it, so the caller reads it again after each wait.
     */
    Optional<Instant> ownerAdmissionDeadline(ZLinkLocationOwnerToken owner) {
        return right.leaseTimeLeft(owner).map(left -> Instant.now().plus(left));
    }

    public boolean acceptsSessionOwnerLease(
            String ownerId, long currentGeneration, long generation) {
        var current = ownerToken;
        var previous = replacedOwnerToken;
        return started
                && current != null
                && current.ownerId().equals(ownerId)
                && current.leaseGeneration() == currentGeneration
                && (currentGeneration == generation
                        || previous != null
                                && previous.ownerId().equals(ownerId)
                                && previous.leaseGeneration() == generation)
                && right.holdsLease(current);
    }

    /** True once the confirmed Store time (§5.1) has reached {@code storeTime}. */
    public boolean hasStoreTimeReached(Instant storeTime) {
        return right.hasStoreTimeReached(storeTime);
    }

    /** The token that the current one replaced in the same Store. */
    public ZLinkLocationOwnerToken recoveryPreviousOwnerToken() {
        return replacedOwnerToken;
    }

    /**
     * This host publishes MeshNode descriptors, so a new lease stays closed until {@link
     * #descriptorPublished} confirms the descriptor that names it (§5). Called before the start.
     */
    public void awaitDescriptorPublication() {
        inStateLane(
                () -> {
                    publishesDescriptors = true;
                    return null;
                });
    }

    /**
     * Runs {@code work} unless the Store was replaced since {@code owner} was issued. The
     * replacement and the work never overlap. True means that it ran.
     */
    public CompletionStage<Boolean> runIfOwnerRemains(
            ZLinkLocationOwnerToken owner, Runnable work) {
        return stateLane.runAsync(
                () -> {
                    if (!owner.ownerId().equals(ownerId)) return false;
                    work.run();
                    return true;
                });
    }

    /** The Store holds the descriptors that name this lease. */
    public void descriptorPublished(ZLinkLocationOwnerToken owner) {
        right.descriptorPublished(owner);
    }

    /**
     * Registers owner-scoped work after each successful renewal. True means that the descriptors
     * already name the lease; false asks to publish them.
     */
    public void setOwnerLeaseRecoveryListener(Function<Boolean, CompletionStage<Void>> listener) {
        inStateLane(
                () -> {
                    ownerLeaseRecoveryListener = listener;
                    return null;
                });
    }

    /** Reports an owner token of this host that ended, before another one admits. */
    public void setOwnerLeaseEndedListener(Consumer<ZLinkLocationOwnerToken> listener) {
        inStateLane(
                () -> {
                    ownerLeaseEndedListener = Objects.requireNonNull(listener, "listener");
                    return null;
                });
    }

    /** Runtime monitoring §6. The signal only schedules projection on the status dispatcher. */
    public void setStoreHealthSignal(Runnable signal) {
        inStateLane(
                () -> {
                    storeHealthSignal = Objects.requireNonNull(signal, "signal");
                    return null;
                });
    }

    /** Reports that every value read from the previous Store is void. */
    public void setStoreReplacedListener(Runnable listener) {
        inStateLane(
                () -> {
                    storeReplacedListener = Objects.requireNonNull(listener, "listener");
                    return null;
                });
    }

    ZLinkLocationRepository locationStore() {
        return stores.unifiedStore();
    }

    public boolean ownerLeaseHealthy() {
        return isOwnerAdmissionOpen();
    }

    public boolean isOwnerAdmissionOpen() {
        return started && right.decision().state() == State.OPEN;
    }

    /**
     * Subscribes to owner admission open/fenced transitions ({@code true} when open, {@code false}
     * when fenced/closed). Notifications run outside {@link #stateLane} in strict FIFO order and do
     * not wait for in-flight Store calls.
     */
    public AutoCloseable addOwnerAdmissionListener(Consumer<Boolean> listener) {
        Objects.requireNonNull(listener, "listener");
        java.util.concurrent.atomic.AtomicBoolean active =
                new java.util.concurrent.atomic.AtomicBoolean(true);
        Consumer<Boolean> guarded =
                open -> {
                    if (active.get()) {
                        listener.accept(open);
                    }
                };
        inStateLane(
                () -> {
                    // The new listener starts from the state that every other listener was told,
                    // so the next change reaches all of them.
                    publishOwnerAdmissionStateCore();
                    boolean currentOpen = lastNotifiedOwnerAdmissionOpen;
                    ownerAdmissionListeners.add(guarded);
                    ownerAdmissionNotificationLane.runAsync(
                            () -> {
                                try {
                                    guarded.accept(currentOpen);
                                } catch (RuntimeException | Error failure) {
                                    LOGGER.log(
                                            Level.WARNING,
                                            "Owner admission listener failed for initial open="
                                                    + currentOpen,
                                            failure);
                                }
                                return null;
                            });
                    return null;
                });
        return () -> {
            active.set(false);
            ownerAdmissionListeners.remove(guarded);
        };
    }

    /** Reports owner admission (§5), which one failed renewal does not close. */
    private void publishOwnerAdmissionStateCore() {
        boolean open = isOwnerAdmissionOpen();
        if (lastNotifiedOwnerAdmissionOpen == open) {
            return;
        }
        lastNotifiedOwnerAdmissionOpen = open;
        if (ownerAdmissionListeners.isEmpty()) {
            return;
        }
        List<Consumer<Boolean>> snapshot = List.copyOf(ownerAdmissionListeners);
        ownerAdmissionNotificationLane.runAsync(
                () -> {
                    for (Consumer<Boolean> listener : snapshot) {
                        try {
                            listener.accept(open);
                        } catch (RuntimeException | Error failure) {
                            LOGGER.log(
                                    Level.WARNING,
                                    "Owner admission listener failed for open=" + open,
                                    failure);
                        }
                    }
                    return null;
                });
    }

    public void ensureOwnerAdmissionOpen() {
        if (!isOwnerAdmissionOpen()) throw ownerLeaseAdmissionClosed();
    }

    public String lastError() {
        return inStateLane(() -> lastError);
    }

    public Instant ownerLeaseRenewedAt() {
        return inStateLane(() -> ownerLeaseRenewedAt);
    }

    /** Runs committed participant cleanup off the lease lane and retries on renewal (§8.3). */
    public CompletionStage<Void> cleanCommitted(
            ZLinkLocationOwnerToken owner,
            Function<ZLinkStoreCancellation, CompletionStage<Void>> operation,
            BooleanSupplier closing) {
        return cleanCommitted(owner, operation, closing, ignored -> {});
    }

    public CompletionStage<Void> cleanCommitted(
            ZLinkLocationOwnerToken owner,
            Function<ZLinkStoreCancellation, CompletionStage<Void>> operation,
            BooleanSupplier closing,
            Consumer<Throwable> onTimeout) {
        var cleanup = new CommittedCleanup(owner, operation, closing, onTimeout);
        cleanup.submit(false);
        return cleanup.done;
    }

    private final class CommittedCleanup {
        private final ZLinkLocationOwnerToken owner;
        private final Function<ZLinkStoreCancellation, CompletionStage<Void>> operation;
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        private final BooleanSupplier closing;
        private final Consumer<Throwable> onTimeout;

        CommittedCleanup(
                ZLinkLocationOwnerToken owner,
                Function<ZLinkStoreCancellation, CompletionStage<Void>> operation,
                BooleanSupplier closing,
                Consumer<Throwable> onTimeout) {
            this.onTimeout = onTimeout;
            this.closing = closing;
            this.owner = owner;
            this.operation = operation;
        }

        boolean stopped() {
            return done.isDone()
                    || !started
                    || owner == null
                    || !owner.equals(ownerToken)
                    || !right.holdsLease(owner);
        }

        boolean blocksRelocation() {
            return !(operation instanceof ZLinkAggregateRelocationCoordinator.InventoryCleanup);
        }

        boolean retryStopped() {
            return closing.getAsBoolean() || stopped();
        }

        void submit(boolean retry) {
            if (retry) {
                if (!pendingCleanup.replace(this, true, false)) return;
            } else {
                pendingCleanup.put(this, false);
            }
            var expired = new java.util.concurrent.atomic.AtomicBoolean();
            ZLinkStoreCancellation.Admission cancellation =
                    () -> expired.get() || (retry ? retryStopped() : stopped());
            var attempt =
                    CompletableFuture.completedFuture(null)
                            .thenComposeAsync(
                                    ignored -> {
                                        if (cancellation.isCancellationRequested()) {
                                            throw new CancellationException();
                                        }
                                        return operation.apply(cancellation);
                                    },
                                    ZLinkExecutionSubmission.infrastructureExecutor());
            withinRenewTimeout(attempt)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    pendingCleanup.remove(this);
                                    done.complete(null);
                                } else {
                                    expired.set(true);
                                    if (failure instanceof OwnerLeaseDeadlineExceeded
                                            && !retryStopped()) onTimeout.accept(failure);
                                    pendingCleanup.replace(this, true);
                                    cancelIfStopped();
                                }
                            });
        }

        void cancelIfStopped() {
            if (retryStopped() && pendingCleanup.remove(this) != null) {
                done.completeExceptionally(new CancellationException("Committed cleanup stopped"));
            }
        }
    }

    boolean hasCleanupRetry() {
        return pendingCleanup.containsValue(Boolean.TRUE);
    }

    public boolean hasPendingCommittedCleanup() {
        return pendingCleanup.keySet().stream().anyMatch(CommittedCleanup::blocksRelocation);
    }

    public void cancelCommittedCleanup() {
        pendingCleanup.keySet().forEach(CommittedCleanup::cancelIfStopped);
    }

    public CompletionStage<Void> start(RoutingId nodeRid) {
        return startWithStopDeadline(nodeRid, null, null);
    }

    public CompletionStage<Void> startWithStopDeadline(
            RoutingId nodeRid,
            Supplier<Long> hostStopDeadline,
            ZLinkTelemetryOwner.Host telemetryHost) {
        Objects.requireNonNull(nodeRid, "nodeRid");
        StartState state =
                inStateLane(
                        () -> {
                            if (started) {
                                return new StartState(startupLifecycle, false, storeJoinEpoch);
                            }
                            right.startWaiters();
                            started = true;
                            storeId = null;
                            long epoch = ++storeJoinEpoch;
                            ownerLeaseRecoveryOperation = null;
                            this.nodeRid = nodeRid;
                            startupLifecycle =
                                    new StartupLifecycle(
                                            new CompletableFuture<>(),
                                            new CompletableFuture<>(),
                                            hostStopDeadline,
                                            new CompletableFuture<>());
                            return new StartState(startupLifecycle, true, epoch);
                        });
        if (state.claim()) {
            StartupLifecycle lifecycle = state.lifecycle();
            stores.unifiedStore().observeStore(storeObserver);
            prepareStore(lifecycle.completion(), state.epoch(), lifecycle.completion()::isCancelled)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    attemptInitialOwnerLeaseClaim(lifecycle, telemetryHost);
                                } else {
                                    lifecycle.cleanup().complete(null);
                                    stateLane
                                            .runAsync(
                                                    () ->
                                                            installStartupClaimCore(
                                                                    lifecycle.completion(),
                                                                    null,
                                                                    null,
                                                                    failure))
                                            .thenCompose(Supplier::get);
                                }
                            });
        }
        return state.lifecycle().completion();
    }

    private final ZLinkStoreObserver storeObserver =
            new ZLinkStoreObserver() {
                @Override
                public void storeAnswered(ZLinkStoreId store, Instant storeNow) {
                    right.storeAnswered(new StoreNews(store, storeNow));
                }

                @Override
                public void ownerLeaseEnded(ZLinkLocationOwnerToken token) {
                    right.leaseLost(token);
                }

                @Override
                public void storeWentBack(ZLinkStoreId wentBackStoreId) {
                    // Recorded where it is seen: no turn starts between this and the turn below.
                    right.storeReplaced(wentBackStoreId);
                    stateLane.runAsync(
                            () -> {
                                if (started && wentBackStoreId.equals(storeId)) {
                                    forgetStoreCore();
                                    renewSoonCore();
                                }
                                return null;
                            });
                }
            };

    private CompletionStage<Void> prepareStore(
            CompletableFuture<Void> lifecycle, long epoch, BooleanSupplier cancelled) {
        var store = stores.unifiedStore();
        ZLinkStoreId known = storeId;
        return (known == null
                        ? store.readOrCreateStoreId(cancelled::getAsBoolean)
                        : CompletableFuture.completedFuture(known))
                .thenCompose(
                        joined -> {
                            inStateLane(
                                    () -> {
                                        requireStoreJoinValidCore(lifecycle, epoch, Long.MAX_VALUE);
                                        applyStoreIdCore(joined);
                                        return null;
                                    });
                            return store.convertStoreFormat(joined, cancelled::getAsBoolean);
                        })
                .thenAccept(
                        result -> {
                            if (result == ZLinkStoreFormatResult.STORE_CHANGED)
                                throw new StoreChangedException();
                        });
    }

    private CompletionStage<ZLinkStoreId> prepareRejoinStore(
            CompletableFuture<Void> lifecycle, PreparedStore start, long deadlineNanos) {
        var store = stores.unifiedStore();
        BooleanSupplier cancelled =
                () ->
                        !started
                                || !ownsStartupCore(lifecycle)
                                || lifecycle.isCancelled()
                                || storeJoinEpoch != start.epoch()
                                || isDeadlineExpired(deadlineNanos);
        return (start.storeId() == null
                        ? store.readOrCreateStoreId(cancelled::getAsBoolean)
                        : CompletableFuture.completedFuture(start.storeId()))
                .thenCompose(
                        joined ->
                                runRenewalInStateLane(
                                        () -> {
                                            requireStoreJoinValidCore(
                                                    lifecycle, start.epoch(), deadlineNanos);
                                            applyStoreIdCore(joined);
                                            return joined;
                                        }))
                .thenCompose(
                        joined ->
                                store.convertStoreFormat(joined, cancelled::getAsBoolean)
                                        .thenApply(
                                                result -> {
                                                    if (result
                                                            == ZLinkStoreFormatResult.STORE_CHANGED)
                                                        throw new StoreChangedException();
                                                    return joined;
                                                }));
    }

    private void applyStoreIdCore(ZLinkStoreId joined) {
        storeId = joined;
        right.storeIdentified(joined);
        stores.unifiedStore().storeIdentified(joined);
    }

    private boolean isDeadlineExpired(long deadlineNanos) {
        return deadlineNanos != Long.MAX_VALUE && deadlineNanos - monotonicNow.getAsLong() <= 0L;
    }

    private void requireStoreJoinValidCore(
            CompletableFuture<Void> lifecycle, long epoch, long deadlineNanos) {
        requireLifecycleCore(lifecycle);
        if (lifecycle.isCancelled() || storeJoinEpoch != epoch)
            throw new CancellationException("owner lease store preparation ended");
        if (isDeadlineExpired(deadlineNanos))
            throw new CompletionException(new OwnerLeaseDeadlineExceeded());
    }

    /**
     * The Store was replaced or went back (Location Store §1). This host then joins it like a new
     * owner: no value of the previous Store and no previous OwnerId may reach it.
     */
    private void forgetStoreCore() {
        right.storeReplaced();
        endOwnerTokenCore();
        replacedOwnerToken = null;
        storeId = null;
        storeJoinEpoch++;
        ownerId = newOwnerId();
        ownOwnerIds.add(ownerId);
        listedObjectHosts.clear();
        endedReservations.clear();
        unconfirmedReservations.clear();
        stores.unifiedStore().storeReplaced();
        storeReplacedListener.run();
        followRightCore();
    }

    /** The token no longer names a lease. Whether that ends the right is decided elsewhere. */
    private void endOwnerTokenCore() {
        if (ownerToken == null) return;
        replacedOwnerToken = ownerToken;
        ownerToken = null;
        cancelCommittedCleanup();
        ownerLeaseEndedListener.accept(replacedOwnerToken);
    }

    /** Skips the rest of the renewal interval. A renewal that still runs is not repeated. */
    private void renewSoonCore() {
        if (heartbeatTask == null) return;
        cancel(heartbeatTask);
        heartbeatTask = null;
        ownerLeaseOperationStartedNanos = monotonicNow.getAsLong() - heartbeatInterval.toNanos();
        startHeartbeatCore();
    }

    public void cancelStartup() {
        cancel(inStateLane(this::startupCompletion));
    }

    public CompletionStage<Void> stop() {
        return stopAt(
                monotonicNow.getAsLong()
                        + ZLinkFrameworkRuntime.DEFAULT_TERMINATION_DEADLINE.toNanos());
    }

    public CompletionStage<Void> stopAt(long deadlineNanos) {
        stopLocalWaiters();
        StopState state =
                inStateLane(
                        () -> {
                            boolean shouldStop = started;
                            started = false;
                            cancelCommittedCleanup();
                            cancel(judgmentTask);
                            judgmentTask = null;
                            ScheduledFuture<?> heartbeat = heartbeatTask;
                            heartbeatTask = null;
                            StartupLifecycle lifecycle = startupLifecycle;
                            CompletableFuture<Void> completion =
                                    lifecycle == null ? null : lifecycle.cleanup();
                            // A Store that did not answer last cannot take the cleanup either.
                            ZLinkLocationOwnerToken token =
                                    shouldStop
                                                    && startupCompletion().isDone()
                                                    && !startupCompletion()
                                                            .isCompletedExceptionally()
                                                    && ownerToken != null
                                                    && right.holdsLease(ownerToken)
                                                    && lastError == null
                                            ? ownerToken
                                            : null;
                            publishOwnerAdmissionStateCore();
                            if (shouldStop) {
                                completion = new CompletableFuture<>();
                                startupLifecycle =
                                        new StartupLifecycle(
                                                lifecycle.completion(),
                                                completion,
                                                lifecycle.hostStopDeadline(),
                                                lifecycle.stopDeadline());
                            }
                            return new StopState(
                                    shouldStop,
                                    heartbeat,
                                    token,
                                    lifecycle,
                                    completion,
                                    ownerLeaseRecoveryOperation,
                                    isolationCleanup);
                        });
        cancel(state.heartbeat());
        cancel(state.recovery() == null ? null : state.recovery().completion());
        if (state.lifecycle() == null) return CompletableFuture.completedFuture(null);
        if (state.shouldStop()) state.lifecycle().stopDeadline().complete(deadlineNanos);
        cancel(state.lifecycle().completion());
        if (!state.shouldStop()) return state.completion();
        ZLinkLocationOwnerToken token = state.token();
        ZLinkStoreCancellation cleanupCancellation =
                () -> deadlineNanos - monotonicNow.getAsLong() <= 0L;
        CompletionStage<Void> cleanup =
                CompletableFuture.allOf(
                                state.lifecycle().cleanup(),
                                state.isolationCleanup(),
                                state.recovery() == null
                                        ? CompletableFuture.completedFuture(null)
                                        : withinDeadline(state.recovery().drained(), deadlineNanos)
                                                .toCompletableFuture())
                        .handle((ignored, failure) -> failure)
                        .thenCompose(
                                pendingFailure ->
                                        (token == null
                                                        ? CompletableFuture.completedFuture(0L)
                                                        : stores.unifiedStore()
                                                                .removeAllByOwner(
                                                                        token, cleanupCancellation))
                                                .thenCompose(
                                                        ignored ->
                                                                token == null
                                                                        ? CompletableFuture
                                                                                .completedFuture(
                                                                                        null)
                                                                        : stores.ownerLeaseStore()
                                                                                .releaseOwnerLease(
                                                                                        token,
                                                                                        cleanupCancellation)
                                                                                .thenApply(
                                                                                        released ->
                                                                                                null))
                                                .thenCompose(
                                                        ignored ->
                                                                stateLane.runAsync(
                                                                        () -> {
                                                                            if (ownsStartupCore(
                                                                                    state.lifecycle()
                                                                                            .completion())) {
                                                                                ownerToken = null;
                                                                            }
                                                                            return null;
                                                                        }))
                                                .handle(
                                                        (ignored, failure) -> {
                                                            if (pendingFailure != null) {
                                                                Throwable original =
                                                                        unwrap(pendingFailure);
                                                                if (failure != null)
                                                                    original.addSuppressed(
                                                                            unwrap(failure));
                                                                throw new CompletionException(
                                                                        original);
                                                            }
                                                            if (failure != null)
                                                                throw new CompletionException(
                                                                        unwrap(failure));
                                                            if (cleanupCancellation
                                                                    .isCancellationRequested())
                                                                throw new CompletionException(
                                                                        new TimeoutException(
                                                                                "host shutdown"
                                                                                        + " deadline"
                                                                                        + " expired"));
                                                            return null;
                                                        }));
        cleanup.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) state.completion().complete(null);
                    else state.completion().completeExceptionally(unwrap(failure));
                });
        return state.completion();
    }

    private CompletableFuture<Void> startupCompletion() {
        return startupLifecycle == null ? null : startupLifecycle.completion();
    }

    public CompletionStage<Boolean> renewOwnerLeaseOnce() {
        if (closed.get()) return CompletableFuture.completedFuture(false);
        try {
            return runLeaseWork(
                    composeRenewal(
                            runRenewalInStateLane(
                                    () -> ownerLeaseRenewalCore(startupCompletion(), ownerToken))));
        } catch (IllegalStateException
                | java.util.concurrent.RejectedExecutionException laneClosed) {
            if (closed.get()) return CompletableFuture.completedFuture(false);
            throw laneClosed;
        }
    }

    private Supplier<CompletionStage<Supplier<CompletionStage<Boolean>>>> ownerLeaseRenewalCore(
            CompletableFuture<Void> lifecycle, ZLinkLocationOwnerToken token) {
        if (nodeRid == null)
            return () ->
                    CompletableFuture.failedFuture(
                            new IllegalStateException(
                                    "Location runtime must be started before renewing its owner"
                                            + " lease."));
        // Joining the Store comes before its claim, so a failure there also waits one interval.
        ownerLeaseOperationStartedNanos = monotonicNow.getAsLong();
        long epoch = storeJoinEpoch;
        var attemptEpoch = new java.util.concurrent.atomic.AtomicLong(epoch);
        Attempt attempt = token == null ? null : startAttemptCore();
        return () ->
                reportRenewalFailure(
                                attempt == null
                                        ? rejoin(lifecycle, attemptEpoch)
                                        : renewOwnerLease(
                                                token, attempt, lifecycle, epoch, attemptEpoch),
                                lifecycle,
                                attemptEpoch,
                                () -> CompletableFuture.completedFuture(false))
                        .thenApply(
                                continuation ->
                                        () ->
                                                reportRenewalFailure(
                                                        continuation.get(),
                                                        lifecycle,
                                                        null,
                                                        false));
    }

    /** Rule 4 looks at the time that passed before the new attempt starts. */
    private Attempt startAttemptCore() {
        Attempt attempt = right.startAttempt();
        ownerLeaseOperationStartedNanos = attempt.startedAt().monotonicNanos();
        followRightCore();
        return attempt;
    }

    /** Completes after renewal adjudication; the continuation owns publication and cleanup. */
    private CompletionStage<Supplier<CompletionStage<Boolean>>> renewOwnerLease(
            ZLinkLocationOwnerToken token,
            Attempt attempt,
            CompletableFuture<Void> lifecycle,
            long epoch,
            java.util.concurrent.atomic.AtomicLong attemptEpoch) {
        CompletionStage<ZLinkOwnerLeaseRenewResult> renewal;
        var discard = isolatedDiscard(lifecycle, epoch, attempt, token);
        try {
            renewal =
                    withinDeadline(
                            () ->
                                    stores.ownerLeaseStore()
                                            .renewOwnerLease(token, ownerLeaseTtl, discard),
                            deadlineOf(attempt));
        } catch (RuntimeException failure) {
            renewal = CompletableFuture.failedFuture(failure);
        }
        return composeRenewal(
                renewal.handle(
                                (result, failure) ->
                                        runRenewalInStateLane(
                                                () ->
                                                        settleRenewalCore(
                                                                token,
                                                                attempt,
                                                                lifecycle,
                                                                attemptEpoch,
                                                                result,
                                                                failure)))
                        .thenCompose(Function.identity()));
    }

    private Supplier<CompletionStage<Supplier<CompletionStage<Boolean>>>> settleRenewalCore(
            ZLinkLocationOwnerToken token,
            Attempt attempt,
            CompletableFuture<Void> lifecycle,
            java.util.concurrent.atomic.AtomicLong attemptEpoch,
            ZLinkOwnerLeaseRenewResult result,
            Throwable failure) {
        boolean current = started && ownsStartupCore(lifecycle) && token.equals(ownerToken);
        if (!current || failure != null) {
            right.attemptUnresolved(attempt);
            if (current && right.isCurrentAttempt(attempt))
                recordRenewalFailureCore(failureMessage(failure));
            followRightCore();
            return () ->
                    CompletableFuture.completedFuture(
                            () -> CompletableFuture.completedFuture(false));
        }
        if (result instanceof ZLinkOwnerLeaseRenewed renewed) {
            right.leaseRenewed(attempt, token, renewed.leaseExpiresAt(), renewed.storeNow());
            recordSuccessfulLeaseCore(renewed.storeNow());
            pendingCleanup.keySet().forEach(cleanup -> cleanup.submit(true));
            followRightCore();
            var work = leaseWorkCore(lifecycle);
            return () -> CompletableFuture.completedFuture(work);
        }
        recordRenewalFailureCore("owner lease renewal was stale");
        right.renewalRefused(attempt, token);
        endOwnerTokenCore();
        followRightCore();
        return () -> rejoin(lifecycle, attemptEpoch);
    }

    /** Takes a new lease after the previous one ended (§5). */
    private CompletionStage<Supplier<CompletionStage<Boolean>>> rejoin(
            CompletableFuture<Void> lifecycle,
            java.util.concurrent.atomic.AtomicLong attemptEpoch) {
        return claimInPreparedStore(lifecycle, attemptEpoch)
                .exceptionallyCompose(
                        failure ->
                                unwrap(failure) instanceof StoreChangedException changed
                                        ? runRenewalInStateLane(
                                                        () -> {
                                                            requireStoreJoinValidCore(
                                                                    lifecycle,
                                                                    changed.storeJoinEpoch(),
                                                                    Long.MAX_VALUE);
                                                            forgetStoreCore();
                                                            return null;
                                                        })
                                                .thenCompose(
                                                        ignored ->
                                                                claimInPreparedStore(
                                                                        lifecycle, attemptEpoch))
                                        : CompletableFuture.failedFuture(failure))
                .thenCompose(ignored -> runRenewalInStateLane(() -> leaseWorkCore(lifecycle)));
    }

    private CompletionStage<Void> claimInPreparedStore(
            CompletableFuture<Void> lifecycle,
            java.util.concurrent.atomic.AtomicLong attemptEpoch) {
        long prepareDeadline =
                saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos());
        PreparedStore start;
        try {
            start =
                    inStateLane(
                            () -> {
                                requireLifecycleCore(lifecycle);
                                if (isDeadlineExpired(prepareDeadline))
                                    throw new CompletionException(new OwnerLeaseDeadlineExceeded());
                                long epoch = ++storeJoinEpoch;
                                attemptEpoch.set(epoch);
                                return new PreparedStore(storeId, epoch);
                            });
        } catch (RuntimeException ended) {
            return CompletableFuture.failedFuture(unwrap(ended));
        }
        return withinDeadline(
                        () -> prepareRejoinStore(lifecycle, start, prepareDeadline),
                        prepareDeadline)
                .thenCompose(
                        joined ->
                                runRenewalInStateLane(
                                        () -> {
                                            requireStoreJoinValidCore(
                                                    lifecycle, start.epoch(), prepareDeadline);
                                            return new PreparedAttempt(joined, startAttemptCore());
                                        }))
                .thenCompose(
                        prepared -> {
                            var discard =
                                    isolatedDiscard(
                                            lifecycle, start.epoch(), prepared.attempt(), null);
                            return resolveOwnerLeaseClaim(
                                            deadlineOf(prepared.attempt()),
                                            claimOwnerLease(prepared.storeId(), discard),
                                            () ->
                                                    !started
                                                            || !ownsStartupCore(lifecycle)
                                                            || lifecycle.isCancelled()
                                                            || storeJoinEpoch != start.epoch()
                                                            || !right.isCurrentAttempt(
                                                                    prepared.attempt()),
                                            discard)
                                    .handle(
                                            (claimed, failure) ->
                                                    installOwnerLease(
                                                            prepared.attempt(),
                                                            claimed,
                                                            failure,
                                                            lifecycle))
                                    .thenCompose(Function.identity());
                        })
                .exceptionallyCompose(
                        failure ->
                                CompletableFuture.failedFuture(
                                        unwrap(failure) instanceof StoreChangedException
                                                ? new StoreChangedException(start.epoch())
                                                : failure));
    }

    private void requireLifecycleCore(CompletableFuture<Void> lifecycle) {
        if (!started || !ownsStartupCore(lifecycle))
            throw new CancellationException("owner lease lifecycle ended");
    }

    private CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
            ZLinkStoreId targetStoreId,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        try {
            return stores.ownerLeaseStore()
                    .claimOwnerLease(ownerId, ownerLeaseTtl, targetStoreId, discard);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private long deadlineOf(Attempt attempt) {
        return saturatingAdd(
                attempt.startedAt().monotonicNanos(), ownerLeaseRenewTimeout.toNanos());
    }

    /**
     * The work that follows a confirmed lease: publishing descriptors, cleaning up what the host
     * discarded, and reading the object hosts that rule 3 depends on.
     */
    private Supplier<CompletionStage<Boolean>> leaseWorkCore(CompletableFuture<Void> lifecycle) {
        if (started
                && ownsStartupCore(lifecycle)
                && !isolatedAuthorities.isEmpty()
                && isolationCleanup.isDone())
            cleanupIsolationInBackground(isolatedAuthorities, startupLifecycle.stopDeadline());
        Runnable scan = objectHostScanCore();
        ZLinkLocationOwnerToken owner = ownerToken;
        // A cleanup that still runs, for example behind a callback, is not joined again.
        var discarded =
                executions.values().stream()
                        .filter(execution -> owner != null && execution.discarded())
                        .filter(execution -> execution.operation == null)
                        .distinct()
                        .toList();
        List<ZLinkObjectReservation> reservations =
                owner == null ? List.of() : List.copyOf(endedReservations);
        List<UnconfirmedReservation> unconfirmed =
                owner == null ? List.of() : List.copyOf(unconfirmedReservations);
        boolean published = owner != null && right.isDescriptorPublished(owner);
        return () -> {
            scan.run();
            var work = new ArrayList<CompletableFuture<Void>>();
            for (var reservation : reservations)
                work.add(cleanupReservation(reservation, owner).toCompletableFuture());
            for (UnconfirmedReservation entry : unconfirmed)
                work.add(cleanupUnconfirmedReservation(entry, owner).toCompletableFuture());
            for (Execution execution : discarded)
                work.add(cleanupExecution(execution, owner).toCompletableFuture());
            work.add(
                    republishAfterOwnerLeaseRecovery(() -> lifecycle, published)
                            .toCompletableFuture());
            return CompletableFuture.allOf(work.toArray(CompletableFuture[]::new))
                    .thenApply(ignored -> true);
        };
    }

    /**
     * A complete MeshNode list of one MeshName of this host. Rule 3 applies while it names another
     * object host; only when it names none does each renewal read the whole namespace.
     */
    public void meshNodesListed(String meshName, List<ZLinkMeshNodeDescriptor> nodes) {
        if (!hostsObjects) return;
        boolean present = namesOtherObjectHost(nodes);
        stateLane.tryPost(
                () -> {
                    listedObjectHosts.put(meshName, present);
                    if (present) right.otherObjectHostsListed(true);
                    return CompletableFuture.completedFuture(null);
                });
    }

    /**
     * The read of the whole namespace, which runs outside the turn because the Store may answer at
     * once. A failed read changes nothing: the last complete list stays valid (§5.1).
     */
    private Runnable objectHostScanCore() {
        if (!hostsObjects || !objectHostScan.isDone() || listedObjectHosts.containsValue(true))
            return () -> {};
        var scan = new CompletableFuture<Void>();
        objectHostScan = scan;
        ZLinkStoreId scanned = storeId;
        long scannedEpoch = storeJoinEpoch;
        long deadlineNanos =
                saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos());
        return () ->
                CompletableFuture.completedFuture(null)
                        .thenCompose(
                                ignored ->
                                        withinDeadline(
                                                () -> locationStore().listAllMeshNodes(),
                                                deadlineNanos))
                        .whenComplete(
                                (nodes, failure) -> {
                                    boolean posted =
                                            stateLane.tryPost(
                                                    () -> {
                                                        if (failure == null
                                                                && started
                                                                && storeJoinEpoch == scannedEpoch
                                                                && Objects.equals(scanned, storeId))
                                                            right.otherObjectHostsListed(
                                                                    namesOtherObjectHost(nodes));
                                                        scan.complete(null);
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    });
                                    if (!posted) scan.complete(null);
                                });
    }

    CompletionStage<Void> objectHostScanCompletion() {
        return objectHostScan.minimalCompletionStage();
    }

    private boolean namesOtherObjectHost(List<ZLinkMeshNodeDescriptor> nodes) {
        return nodes.stream()
                .anyMatch(
                        node ->
                                node.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                                        && !ownOwnerIds.contains(node.ownerId()));
    }

    CompletionStage<Void> isolationCleanupCompletion() {
        return isolationCleanup.minimalCompletionStage();
    }

    // The state lane schedules at most one cleanup. Only the worker may touch the Store here.
    private void cleanupIsolationInBackground(
            Set<String> observed, CompletableFuture<Long> stopDeadline) {
        var keys = List.copyOf(observed);
        // Deleting a marker advances the revision. Re-read each marker after the preceding CAS.
        var work = new ArrayList<Supplier<CompletionStage<Void>>>();
        for (String key : keys)
            work.add(
                    () ->
                            locationStore()
                                    .cleanupIsolation(key, () -> !started || stopDeadline.isDone())
                                    .thenCompose(
                                            deleted -> {
                                                if (!deleted)
                                                    return CompletableFuture.completedFuture(null);
                                                return stateLane.runAsync(
                                                        () -> {
                                                            if (isolatedAuthorities == observed)
                                                                observed.remove(key);
                                                            return null;
                                                        });
                                            }));
        isolationCleanup =
                CompletableFuture.completedFuture(null)
                        .thenComposeAsync(
                                ignored ->
                                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages
                                                .completeAll(work),
                                ZLinkExecutionSubmission.infrastructureExecutor())
                        .handle(
                                (ignored, failure) -> {
                                    if (failure != null
                                            && !(unwrap(failure) instanceof CancellationException))
                                        ZLinkTelemetryOwner.log(
                                                null,
                                                LOGGER,
                                                Level.WARNING,
                                                () ->
                                                        "location.authority_isolation_cleanup_failed"
                                                                + " keys="
                                                                + String.join(",", keys)
                                                                        .replace("\0", "\\0"),
                                                unwrap(failure));
                                    return null;
                                });
    }

    private CompletionStage<Void> cleanupExecution(
            Execution execution, ZLinkLocationOwnerToken owner) {
        return stateLane
                .<Supplier<CompletionStage<Void>>>runAsync(
                        () -> {
                            if (execution.operation != null) {
                                var running = execution.operation;
                                return () -> running;
                            }
                            if (!isTrackedCore(execution)) {
                                return () -> CompletableFuture.completedFuture(null);
                            }
                            var completion = new CompletableFuture<Void>();
                            execution.operation = completion;
                            boolean isolated =
                                    execution.key != null
                                            && isolatedAuthorities.contains(execution.key);
                            return () ->
                                    CompletableFuture.completedFuture(null)
                                            .thenCompose(
                                                    ignored ->
                                                            cleanupDiscardedExecution(
                                                                    execution, owner, isolated))
                                            .whenComplete(
                                                    (ignored, failure) ->
                                                            completeExecution(
                                                                    execution,
                                                                    completion,
                                                                    failure));
                        })
                .thenCompose(Supplier::get);
    }

    /**
     * Waits until the object has ended here, whether or not its local disposal failed: the discard
     * is recorded, so the record names no running object (§5.1). Only an isolated authority needs
     * proof of the disposal (§3.5).
     */
    private CompletionStage<Void> cleanupDiscardedExecution(
            Execution execution, ZLinkLocationOwnerToken owner, boolean isolated) {
        CompletableFuture<Void> disposal = execution.localCompletion;
        if (disposal == null) return CompletableFuture.completedFuture(null);
        CompletionStage<Boolean> cleanup =
                (isolated ? disposal : disposal.handle((ignored, failure) -> (Void) null))
                        // Local disposal can complete inside a turn of this lane.
                        .thenComposeAsync(
                                ignored ->
                                        stateLane.runAsync(
                                                () ->
                                                        executions.values().stream()
                                                                .filter(
                                                                        child ->
                                                                                child != execution
                                                                                        && child
                                                                                                .discarded()
                                                                                        && execution
                                                                                                        .key
                                                                                                != null
                                                                                        && execution
                                                                                                .key
                                                                                                .equals(
                                                                                                        child
                                                                                                                .parent
                                                                                                                .get()))
                                                                .distinct()
                                                                .toList()),
                                ZLinkExecutionSubmission.infrastructureExecutor())
                        .thenCompose(
                                children ->
                                        CompletableFuture.allOf(
                                                        children.stream()
                                                                .map(
                                                                        child ->
                                                                                cleanupExecution(
                                                                                                child,
                                                                                                owner)
                                                                                        .toCompletableFuture())
                                                                .toArray(CompletableFuture[]::new))
                                                .thenCompose(
                                                        ignored ->
                                                                stateLane.runAsync(
                                                                        () ->
                                                                                children.stream()
                                                                                        .noneMatch(
                                                                                                this
                                                                                                        ::isTrackedCore))))
                        .thenCompose(
                                membersDone -> {
                                    if (!membersDone)
                                        return CompletableFuture.completedFuture(false);
                                    var confirmed = execution.confirmed;
                                    return confirmed == null
                                            ? CompletableFuture.completedFuture(true)
                                            : locationStore()
                                                    .cleanupDiscarded(
                                                            execution.key,
                                                            confirmed,
                                                            owner,
                                                            () -> false);
                                });
        return cleanup.thenCompose(
                done ->
                        stateLane.runAsync(
                                () -> {
                                    if (done && !isolationDisposalPendingCore(execution)) {
                                        executions.remove(execution, execution);
                                        executions.remove(
                                                execution.key == null ? execution : execution.key,
                                                execution);
                                    }
                                    return null;
                                }));
    }

    /** Isolation can begin while a normal cleanup, which needs no proof of disposal, runs. */
    private boolean isolationDisposalPendingCore(Execution execution) {
        if (execution.key == null || !isolatedAuthorities.contains(execution.key)) return false;
        var disposal = execution.localCompletion;
        return !disposal.isDone() || disposal.isCompletedExceptionally();
    }

    private boolean isTrackedCore(Execution execution) {
        return executions.get(execution) == execution
                || execution.key != null && executions.get(execution.key) == execution;
    }

    private void completeExecution(
            Execution execution, CompletableFuture<Void> completion, Throwable failure) {
        stateLane
                .runAsync(
                        () -> {
                            if (execution.operation == completion) execution.operation = null;
                            return null;
                        })
                .whenComplete(
                        (ignored, laneFailure) -> {
                            Throwable terminal = laneFailure == null ? failure : laneFailure;
                            if (terminal == null) completion.complete(null);
                            else completion.completeExceptionally(unwrap(terminal));
                        });
    }

    public ZLinkUnconfirmedReservationTracker unconfirmedReservationTracker() {
        return new ZLinkUnconfirmedReservationTracker() {
            @Override
            public Handle track(
                    String authorityKey, String reservationId, ZLinkLocationOwnerToken owner) {
                var entry = new UnconfirmedReservation(authorityKey, reservationId, owner);
                return new Handle() {
                    @Override
                    public Write writeSubmitted() {
                        return entry.beginWrite(unconfirmedReservations);
                    }

                    @Override
                    public boolean tryContinue() {
                        return entry.tryContinue(unconfirmedReservations);
                    }

                    @Override
                    public void markCreationFinished() {
                        entry.markCreationFinished(unconfirmedReservations);
                    }

                    @Override
                    public void finishProcessing() {
                        entry.finishProcessing(unconfirmedReservations);
                    }

                    @Override
                    public void finishUnconfirmedCleanup() {
                        entry.finishUnconfirmedCleanup(unconfirmedReservations);
                    }
                };
            }

            @Override
            public void finishReservation(String reservationId) {
                if (reservationId == null) return;
                for (UnconfirmedReservation entry : unconfirmedReservations) {
                    if (reservationId.equals(entry.reservationId)) {
                        entry.markCreationFinished(unconfirmedReservations);
                    }
                }
            }

            @Override
            public void releaseUnconfirmedReservation(String reservationId) {
                if (reservationId == null) return;
                for (UnconfirmedReservation entry : unconfirmedReservations) {
                    if (reservationId.equals(entry.reservationId)) {
                        entry.releaseContinued();
                    }
                }
            }
        };
    }

    private static final class UnconfirmedReservation {
        enum State {
            /** Creation flow owns this reservation; renewal cleanup must not touch it. */
            PROCESSING,
            /** Creation flow confirmed the reservation applied and is finishing creation. */
            CONTINUED,
            /**
             * Processing ended with at least one unanswered write; eligible for renewal cleanup.
             */
            AWAITING_CLEANUP,
            /** Renewal cleanup is currently reading or aborting this reservation. */
            CLEANING,
            /** All writes answered, creation finished, cleanup deleted it, or owner lease ended. */
            RESOLVED
        }

        final String authorityKey;
        final String reservationId;
        final ZLinkLocationOwnerToken owner;
        private State state = State.PROCESSING;
        private int inFlightWrites;
        private int unansweredWrites;
        private boolean continued;
        private boolean processingEnded;

        UnconfirmedReservation(
                String authorityKey, String reservationId, ZLinkLocationOwnerToken owner) {
            this.authorityKey = authorityKey;
            this.reservationId = reservationId;
            this.owner = owner;
        }

        synchronized ZLinkUnconfirmedReservationTracker.Write beginWrite(
                Set<UnconfirmedReservation> tracked) {
            if (state != State.PROCESSING) {
                return null;
            }
            inFlightWrites++;
            tracked.add(this);
            var completed = new java.util.concurrent.atomic.AtomicBoolean();
            return new ZLinkUnconfirmedReservationTracker.Write() {
                @Override
                public void answered() {
                    if (completed.compareAndSet(false, true)) {
                        endWrite(tracked, false);
                    }
                }

                @Override
                public void unanswered() {
                    if (completed.compareAndSet(false, true)) {
                        endWrite(tracked, true);
                    }
                }
            };
        }

        private synchronized void endWrite(
                Set<UnconfirmedReservation> tracked, boolean unanswered) {
            inFlightWrites--;
            if (unanswered) {
                unansweredWrites++;
            }
            if (processingEnded && inFlightWrites == 0) {
                resolveOrAwaitCleanup(tracked);
            }
        }

        synchronized boolean tryContinue(Set<UnconfirmedReservation> tracked) {
            if (state != State.PROCESSING) {
                return false;
            }
            if (inFlightWrites == 0 && unansweredWrites == 0) {
                state = State.RESOLVED;
                tracked.remove(this);
            } else {
                continued = true;
                state = State.CONTINUED;
            }
            return true;
        }

        synchronized void markCreationFinished(Set<UnconfirmedReservation> tracked) {
            state = State.RESOLVED;
            tracked.remove(this);
        }

        synchronized void releaseContinued() {
            if (state != State.CONTINUED) return;
            // Continuing proved Reserve applied. Recheck its outcome after creation ends.
            state = State.AWAITING_CLEANUP;
        }

        synchronized boolean mayStillApply() {
            return unansweredWrites > 0 && !continued;
        }

        synchronized void finishProcessing(Set<UnconfirmedReservation> tracked) {
            processingEnded = true;
            if (inFlightWrites == 0) {
                resolveOrAwaitCleanup(tracked);
            }
        }

        synchronized void finishUnconfirmedCleanup(Set<UnconfirmedReservation> tracked) {
            processingEnded = true;
            unansweredWrites++;
            tracked.add(this);
            if (inFlightWrites == 0) {
                resolveOrAwaitCleanup(tracked);
            }
        }

        private void resolveOrAwaitCleanup(Set<UnconfirmedReservation> tracked) {
            if (state == State.CLEANING || state == State.RESOLVED) {
                return;
            }
            if (unansweredWrites > 0) {
                state = State.AWAITING_CLEANUP;
            } else {
                state = State.RESOLVED;
                tracked.remove(this);
            }
        }

        synchronized boolean tryBeginCleanup(ZLinkLocationOwnerToken currentOwner) {
            if (inFlightWrites > 0) {
                return false;
            }
            if (state == State.AWAITING_CLEANUP) {
                state = State.CLEANING;
                return true;
            }
            if (state == State.CONTINUED && !owner.equals(currentOwner)) {
                state = State.CLEANING;
                return true;
            }
            return false;
        }

        synchronized void endCleanup(Set<UnconfirmedReservation> tracked, boolean resolved) {
            if (state != State.CLEANING) {
                return;
            }
            if (resolved) {
                state = State.RESOLVED;
                tracked.remove(this);
            } else {
                state = State.AWAITING_CLEANUP;
            }
        }
    }

    private CompletionStage<Void> cleanupUnconfirmedReservation(
            UnconfirmedReservation entry, ZLinkLocationOwnerToken owner) {
        if (!entry.tryBeginCleanup(owner)) {
            return CompletableFuture.completedFuture(null);
        }
        boolean ownLeaseLive = entry.owner.equals(owner);
        ZLinkLocationRepository store = locationStore();
        return store.read(entry.authorityKey, () -> false)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkAuthorityMissing) {
                                // §7.1: while this lease is live, a single Missing read does not
                                // prove an unanswered write cannot still apply later.
                                return CompletableFuture.completedFuture(
                                        !ownLeaseLive || !entry.mayStillApply());
                            }
                            if (!(read instanceof ZLinkAuthoritySnapshot current)) {
                                return CompletableFuture.completedFuture(false);
                            }
                            String storedReservationId =
                                    current.pendingCreation()
                                            .map(ZLinkPendingObjectCreation::reservationId)
                                            .orElse(null);
                            if (!entry.reservationId.equals(storedReservationId)) {
                                // §7.1: another record may later be removed, leaving Missing for
                                // our unanswered write while this lease is still live.
                                return CompletableFuture.completedFuture(
                                        !ownLeaseLive || !entry.mayStillApply());
                            }
                            ZLinkObjectReservation reservation =
                                    ZLinkObjectReservation.fromSnapshot(
                                            entry.authorityKey, current, entry.reservationId);
                            return ownLeaseLive
                                    ? store.abort(reservation, () -> false)
                                            .thenApply(
                                                    result ->
                                                            result != ZLinkObjectAbortResult.STALE)
                                    : store.releaseEndedReservation(
                                            entry.authorityKey,
                                            current.storeVersion(),
                                            () -> false);
                        })
                .whenComplete(
                        (done, failure) ->
                                entry.endCleanup(
                                        unconfirmedReservations,
                                        failure == null && Boolean.TRUE.equals(done)))
                .thenAccept(ignored -> {});
    }

    /**
     * Removes what a creation that lost its right left in the Store (§5.1). Nobody is waited for:
     * this process ran the creation itself. An unknown Ready write is settled here as well, and if
     * it was applied the object is cleaned up like any discarded Ready object (§10).
     */
    private CompletionStage<Void> cleanupReservation(
            ZLinkObjectReservation reservation, ZLinkLocationOwnerToken owner) {
        ZLinkLocationRepository store = locationStore();
        String key = reservation.authorityKey();
        return store.read(key, () -> false)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot current)
                                    || !isReservedAs(current, reservation))
                                return CompletableFuture.completedFuture(true);
                            if (current.pendingCreation().isEmpty())
                                return store.cleanupDiscarded(key, current, owner, () -> false);
                            return reservation.targetOwner().equals(owner)
                                    ? store.abort(reservation, () -> false)
                                            .thenApply(
                                                    result ->
                                                            result != ZLinkObjectAbortResult.STALE)
                                    : store.releaseEndedReservation(
                                            key, current.storeVersion(), () -> false);
                        })
                .thenAccept(
                        done -> {
                            if (done) endedReservations.remove(reservation);
                        });
    }

    /**
     * Settles what an object that ended on this host left under {@code authorityKey}, before this
     * host reads the record. A Ready whose write got no answer can stand there although its object
     * has already ended here, and so does the record of a discarded object until its cleanup has
     * removed it. Neither reference may be handed out, and the object is not started again from
     * such a record (§5.1, §7, §10). An ended object that still runs here answers at once: the
     * caller can be its own handler.
     */
    public CompletionStage<Void> settleEndedCreation(String authorityKey) {
        Execution listed = executions.get(authorityKey);
        Execution discarded = listed != null && listed.discarded() ? listed : null;
        var left =
                endedReservations.isEmpty()
                        ? List.<ZLinkObjectReservation>of()
                        : endedReservations.stream()
                                .filter(
                                        reservation ->
                                                reservation.authorityKey().equals(authorityKey))
                                .toList();
        if (left.isEmpty() && discarded == null) return CompletableFuture.completedFuture(null);
        ZLinkLocationOwnerToken owner = ownerToken;
        if (owner == null) return CompletableFuture.failedFuture(ownerLeaseAdmissionClosed());
        var old = discarded == null ? null : discarded.confirmed;
        if (old != null && left.isEmpty()) {
            // The requester may already have fenced this execution out of the Store. Local
            // disposal then belongs to target admission, not to the earlier Store fence.
            return authorityReplaced(authorityKey, old)
                    .thenCompose(
                            newer ->
                                    newer
                                            ? CompletableFuture.completedFuture(null)
                                            : settleEndedRecord(
                                                    authorityKey, owner, left, discarded, old));
        }
        return settleEndedRecord(authorityKey, owner, left, discarded, null);
    }

    private CompletionStage<Boolean> authorityReplaced(
            String authorityKey, ZLinkAuthoritySnapshot old) {
        return systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromStageSupplier(
                        () -> locationStore().read(authorityKey, () -> false))
                .handle(
                        (current, failure) ->
                                failure == null
                                        && (current instanceof ZLinkAuthorityMissing
                                                || (current instanceof ZLinkAuthoritySnapshot live
                                                        && live.objectGeneration()
                                                                > old.objectGeneration())));
    }

    private CompletionStage<Void> settleEndedRecord(
            String authorityKey,
            ZLinkLocationOwnerToken owner,
            List<ZLinkObjectReservation> left,
            Execution discarded,
            ZLinkAuthoritySnapshot old) {
        var cleanups = new ArrayList<CompletableFuture<?>>();
        for (var reservation : left)
            cleanups.add(cleanupReservation(reservation, owner).toCompletableFuture());
        boolean started = discarded != null && discarded.localCompletion.isDone();
        if (started)
            cleanups.add(
                    cleanupExecution(discarded, owner)
                            .handle((done, failure) -> null)
                            .toCompletableFuture());
        return CompletableFuture.allOf(cleanups.toArray(CompletableFuture[]::new))
                .thenCompose(
                        ignored -> {
                            if (left.stream().anyMatch(endedReservations::contains))
                                return endedUnavailable();
                            if (discarded == null || executions.get(authorityKey) != discarded)
                                return CompletableFuture.completedFuture(null);
                            if (old == null) return endedUnavailable();
                            return recheckEndedExecution(
                                    authorityKey, old, discarded, owner, started);
                        });
    }

    // The first read may predate the Store fence. Never wait for our own running handler.
    private CompletionStage<Void> recheckEndedExecution(
            String key,
            ZLinkAuthoritySnapshot old,
            Execution discarded,
            ZLinkLocationOwnerToken owner,
            boolean cleanupStarted) {
        return authorityReplaced(key, old)
                .thenCompose(
                        replaced -> {
                            if (replaced || executions.get(key) != discarded)
                                return CompletableFuture.completedFuture(null);
                            if (cleanupStarted || !discarded.localCompletion.isDone())
                                return endedUnavailable();
                            return cleanupExecution(discarded, owner)
                                    .handle((done, failure) -> (Void) null)
                                    .thenCompose(
                                            done ->
                                                    executions.get(key) == discarded
                                                            ? endedUnavailable()
                                                            : CompletableFuture.completedFuture(
                                                                    null));
                        });
    }

    private static CompletionStage<Void> endedUnavailable() {
        return CompletableFuture.failedFuture(
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "An ended object of this ID is still in the Store."));
    }

    private static boolean isReservedAs(
            ZLinkAuthoritySnapshot current, ZLinkObjectReservation reservation) {
        return current.objectGeneration() == reservation.objectGeneration()
                && current.authorityOwnerGeneration() == reservation.authorityOwnerGeneration()
                && current.ownerId().equals(reservation.targetOwner().ownerId());
    }

    /** Records renewal failures only for the lifecycle that requested them. */
    private <T> CompletionStage<T> reportRenewalFailure(
            CompletionStage<T> renewal,
            CompletableFuture<Void> lifecycle,
            java.util.concurrent.atomic.AtomicLong attemptEpoch,
            T failedResult) {
        return renewal.exceptionallyCompose(
                failure ->
                        runRenewalInStateLane(
                                () -> {
                                    boolean superseded =
                                            unwrap(failure) instanceof CancellationException
                                                    && attemptEpoch != null
                                                    && storeJoinEpoch != attemptEpoch.get();
                                    if (started && ownsStartupCore(lifecycle) && !superseded) {
                                        recordRenewalFailureCore(failureMessage(failure));
                                    }
                                    return failedResult;
                                }));
    }

    private void recordRenewalFailureCore(String message) {
        recordFailureCore(message);
        recordLeaseFailure();
    }

    private boolean ownsStartupCore(CompletableFuture<Void> completion) {
        return startupCompletion() == completion;
    }

    private CompletionStage<ZLinkOwnerLeaseClaimed> resolveOwnerLeaseClaim(
            long deadlineNanos,
            CompletionStage<ZLinkOwnerLeaseClaimResult> claimOperation,
            BooleanSupplier cancelled,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        String claimant = ownerId;
        Supplier<CompletionStage<ZLinkOwnerLeaseReadResult>> confirm =
                () ->
                        withinDeadline(
                                () ->
                                        cancelled.getAsBoolean()
                                                ? CompletableFuture.failedFuture(
                                                        new CancellationException())
                                                : stores.ownerLeaseStore()
                                                        .confirmOwnerLease(claimant, discard),
                                deadlineNanos);
        return withinDeadline(claimOperation, deadlineNanos)
                .handle(
                        (result, failure) ->
                                failure == null && !(result instanceof ZLinkOwnerLeaseClaimConflict)
                                        ? CompletableFuture.completedFuture(result)
                                        : confirmClaim(claimant, result, failure, confirm))
                .thenCompose(Function.identity())
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkOwnerLeaseClaimed claimed) {
                                return CompletableFuture.completedFuture(claimed);
                            }
                            if (result instanceof ZLinkOwnerLeaseClaimStoreChanged)
                                return CompletableFuture.failedFuture(new StoreChangedException());
                            return CompletableFuture.failedFuture(
                                    new OwnerLeaseClaimRejectedException(
                                            result instanceof ZLinkOwnerLeaseGenerationExhausted
                                                    ? "owner lease generation is exhausted"
                                                    : "owner lease is already claimed"));
                        });
    }

    /** An exact read settles a conflict or an unknown claim result (Location runtime §10). */
    private static CompletableFuture<ZLinkOwnerLeaseClaimResult> confirmClaim(
            String claimant,
            ZLinkOwnerLeaseClaimResult conflict,
            Throwable claimFailure,
            Supplier<CompletionStage<ZLinkOwnerLeaseReadResult>> confirm) {
        return CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> confirm.get())
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkOwnerLeaseFound found
                                    && claimant.equals(found.token().ownerId()))
                                return CompletableFuture
                                        .<ZLinkOwnerLeaseClaimResult>completedFuture(
                                                new ZLinkOwnerLeaseClaimed(
                                                        found.token(),
                                                        found.leaseExpiresAt(),
                                                        found.storeNow()));
                            return claimFailure == null
                                    ? CompletableFuture.completedFuture(conflict)
                                    : CompletableFuture.failedFuture(claimFailure);
                        })
                .exceptionallyCompose(
                        failure ->
                                claimFailure == null
                                        ? CompletableFuture.completedFuture(conflict)
                                        : CompletableFuture.failedFuture(failure));
    }

    private CompletionStage<Void> installOwnerLease(
            Attempt attempt,
            ZLinkOwnerLeaseClaimed claimed,
            Throwable failure,
            CompletableFuture<Void> lifecycle) {
        return runRenewalInStateLane(
                () -> {
                    if (failure != null || !started || !ownsStartupCore(lifecycle)) {
                        right.attemptUnresolved(attempt);
                        followRightCore();
                        requireLifecycleCore(lifecycle);
                        throw new CompletionException(unwrap(failure));
                    }
                    installOwnerLeaseCore(attempt, claimed);
                    return null;
                });
    }

    private void installOwnerLeaseCore(Attempt attempt, ZLinkOwnerLeaseClaimed claimed) {
        // A lease that an exact read found has already used up a part of its TTL (§10).
        Duration age =
                ownerLeaseTtl.minus(Duration.between(claimed.storeNow(), claimed.leaseExpiresAt()));
        right.leaseClaimed(
                attempt,
                claimed.token(),
                claimed.leaseExpiresAt(),
                claimed.storeNow(),
                age.isNegative() ? Duration.ZERO : age);
        if (!right.holdsLease(claimed.token())) {
            followRightCore();
            throw new IllegalStateException("The claimed owner lease has already ended.");
        }
        if (!claimed.token().equals(ownerToken)) endOwnerTokenCore();
        ownerToken = claimed.token();
        stores.unifiedStore().ownerLeaseAccepted(ownerToken);
        if (!publishesDescriptors) right.descriptorPublished(ownerToken);
        recordSuccessfulLeaseCore(claimed.storeNow());
        followRightCore();
    }

    /**
     * Bounds the complete descriptor repository operation, including confirmation reads, by the
     * existing renew timeout. The Store stage and its input remain alive after the caller's
     * deadline; only this wait completes, so late Store results can finish normally.
     */
    public <T> CompletionStage<T> writeDescriptor(Supplier<CompletionStage<T>> write) {
        long deadlineNanos =
                saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos());
        return stateLane
                .runAsync(
                        () ->
                                ownerLeaseRecoveryOperation == null
                                        ? null
                                        : ownerLeaseRecoveryOperation.completion())
                .thenCompose(
                        recovery -> {
                            if (recovery != null && recovery.isCompletedExceptionally()) {
                                return recovery.<T>thenApply(ignored -> null);
                            }
                            var completion =
                                    withinDeadline(write, deadlineNanos).toCompletableFuture();
                            if (recovery != null) {
                                recovery.whenComplete(
                                        (ignored, failure) -> {
                                            if (failure != null)
                                                completion.completeExceptionally(unwrap(failure));
                                        });
                            }
                            return completion;
                        });
    }

    /** Waits for a Store operation that already started, at most for the renew timeout. */
    public <T> CompletionStage<T> withinRenewTimeout(CompletionStage<T> operation) {
        return withinDeadline(
                operation,
                saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos()));
    }

    private <T> CompletionStage<T> withinDeadline(
            CompletionStage<T> operation, long deadlineNanos) {
        CompletableFuture<T> completion = new CompletableFuture<>();
        operation.whenComplete(
                (result, failure) -> {
                    if (failure == null) completion.complete(result);
                    else completion.completeExceptionally(failure);
                });
        if (completion.isDone()) return completion;
        long remainingNanos = deadlineNanos - monotonicNow.getAsLong();
        if (remainingNanos <= 0L) {
            completion.completeExceptionally(new OwnerLeaseDeadlineExceeded());
            return completion;
        }
        pendingDeadlineCompletions.add(completion);
        if (closed.get()) {
            pendingDeadlineCompletions.remove(completion);
            completion.completeExceptionally(runtimeClosed());
            return completion;
        }
        ScheduledFuture<?> timeout;
        try {
            timeout =
                    heartbeatExecutor.schedule(
                            () ->
                                    completion.completeExceptionally(
                                            new OwnerLeaseDeadlineExceeded()),
                            remainingNanos,
                            TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException rejected) {
            pendingDeadlineCompletions.remove(completion);
            if (!closed.get() && !heartbeatExecutor.isShutdown()) {
                throw rejected;
            }
            completion.completeExceptionally(runtimeClosed());
            return completion;
        } catch (Throwable failure) {
            pendingDeadlineCompletions.remove(completion);
            throw failure;
        }
        completion.whenComplete(
                (result, failure) -> {
                    pendingDeadlineCompletions.remove(completion);
                    timeout.cancel(false);
                });
        if (closed.get()) {
            pendingDeadlineCompletions.remove(completion);
            completion.completeExceptionally(runtimeClosed());
        }
        return completion;
    }

    private <T> CompletionStage<T> withinDeadline(
            Supplier<CompletionStage<T>> operation, long deadlineNanos) {
        if (deadlineNanos - monotonicNow.getAsLong() <= 0L) {
            return CompletableFuture.failedFuture(new OwnerLeaseDeadlineExceeded());
        }
        try {
            return withinDeadline(operation.get(), deadlineNanos);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /**
     * Runs the same owner-scoped work at startup and after renewal, with one in-flight operation.
     */
    public CompletionStage<Void> publishWithStartupOwnerLease() {
        return republishAfterOwnerLeaseRecovery(this::startupCompletion, false);
    }

    private CompletionStage<Void> republishAfterOwnerLeaseRecovery(
            Supplier<CompletableFuture<Void>> lifecycleSource, boolean published) {
        var drained = new CompletableFuture<Void>();
        var publicationWait =
                stateLane
                        .<Supplier<CompletionStage<Void>>>runAsync(
                                () -> {
                                    var lifecycle = lifecycleSource.get();
                                    ZLinkLocationOwnerToken owner = ownerToken;
                                    if (!started
                                            || !ownsStartupCore(lifecycle)
                                            || ownerLeaseRecoveryListener == null
                                            || owner == null)
                                        return () -> CompletableFuture.completedFuture(null);
                                    boolean effectivePublished =
                                            published && right.isDescriptorPublished(owner);
                                    if (ownerLeaseRecoveryOperation != null
                                            && !ownerLeaseRecoveryOperation.completion().isDone()) {
                                        var running = ownerLeaseRecoveryOperation.completion();
                                        if (owner.equals(ownerLeaseRecoveryOperation.owner())
                                                && (!ownerLeaseRecoveryOperation.published()
                                                        || effectivePublished)) {
                                            return () -> running;
                                        }
                                        return () ->
                                                running.handle(
                                                                (ignored, failure) ->
                                                                        republishAfterOwnerLeaseRecovery(
                                                                                lifecycleSource,
                                                                                effectivePublished))
                                                        .thenCompose(Function.identity());
                                    }
                                    var previousDrain =
                                            ownerLeaseRecoveryOperation == null
                                                    ? CompletableFuture.<Void>completedFuture(null)
                                                    : ownerLeaseRecoveryOperation.drained();
                                    var operation =
                                            new RecoveryPublication(
                                                    owner,
                                                    effectivePublished,
                                                    new CompletableFuture<>(),
                                                    new CompletableFuture<>());
                                    ownerLeaseRecoveryOperation = operation;
                                    var listener = ownerLeaseRecoveryListener;
                                    return () -> {
                                        retireWhenDrained(operation, previousDrain, drained);
                                        return runPublication(
                                                operation.completion(),
                                                lifecycle,
                                                () -> listener.apply(effectivePublished));
                                    };
                                })
                        .thenCompose(Supplier::get);
        // Each replacement retains preceding listener and cancellation drains.
        // Completion permits a fresh publication; drain remains the shutdown barrier.
        publicationWait.whenComplete((ignored, failure) -> drained.complete(null));
        return publicationWait;
    }

    private void retireWhenDrained(
            RecoveryPublication operation,
            CompletableFuture<Void> previousDrain,
            CompletableFuture<Void> drained) {
        CompletableFuture.allOf(previousDrain, drained)
                .thenCompose(
                        ignored ->
                                stateLane.runAsync(
                                        () -> {
                                            if (ownerLeaseRecoveryOperation == operation)
                                                ownerLeaseRecoveryOperation = null;
                                            return null;
                                        }))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) operation.drained().complete(null);
                            else operation.drained().completeExceptionally(unwrap(failure));
                        });
    }

    /**
     * A publication that fails leaves the host as it is: a lease whose descriptor is not confirmed
     * stays closed, and one whose descriptor is confirmed stays open (§5). A definite failure also
     * asks the host for its stop deadline.
     */
    private CompletionStage<Void> runPublication(
            CompletableFuture<Void> completion,
            CompletableFuture<Void> lifecycle,
            Supplier<CompletionStage<Void>> publish) {
        if (completion.isDone()) return completion;
        var publication =
                CompletableFuture.<Void>completedFuture(null).thenCompose(ignored -> publish.get());
        completion.whenComplete(
                (ignored, failure) -> {
                    if (completion.isCancelled()) publication.cancel(false);
                });
        publication.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        completion.complete(null);
                        return;
                    }
                    Throwable cause = unwrap(failure);
                    if (!(cause instanceof UnconfirmedPublicationException)) {
                        Supplier<Long> cleanup =
                                inStateLane(
                                        () -> {
                                            if (!started || !ownsStartupCore(lifecycle))
                                                return null;
                                            // The shutdown that starts here reads this failure.
                                            recordFailureCore(failureMessage(cause));
                                            return startupLifecycle.hostStopDeadline();
                                        });
                        if (cleanup != null) cleanup.get();
                    }
                    completion.completeExceptionally(cause);
                });
        return completion;
    }

    private void attemptInitialOwnerLeaseClaim(
            StartupLifecycle lifecycle, ZLinkTelemetryOwner.Host telemetryHost) {
        CompletableFuture<Void> completion = lifecycle.completion();
        long[] epoch = new long[1];
        PreparedAttempt startedAttempt =
                inStateLane(
                        () -> {
                            if (!started || !ownsStartupCore(completion) || completion.isDone())
                                return null;
                            epoch[0] = storeJoinEpoch;
                            return new PreparedAttempt(storeId, startAttemptCore());
                        });
        if (startedAttempt == null) {
            lifecycle.cleanup().complete(null);
            return;
        }
        Attempt attempt = startedAttempt.attempt();
        var discard = isolatedDiscard(completion, epoch[0], attempt, null);
        CompletionStage<ZLinkOwnerLeaseClaimResult> claimOperation =
                claimOwnerLease(startedAttempt.storeId(), discard);
        CompletionStage<ZLinkLocationOwnerToken> terminalClaim =
                claimOperation.handle(
                        (result, failure) ->
                                result instanceof ZLinkOwnerLeaseClaimed claimed
                                        ? claimed.token()
                                        : null);
        completion
                .handle(
                        (ignored, failure) -> {
                            if (failure == null
                                    || !(unwrap(failure) instanceof CancellationException)) {
                                return terminalClaim.thenApply(token -> (Void) null);
                            }
                            if (!lifecycle.stopDeadline().isDone()) {
                                Supplier<Long> hostStopDeadline = lifecycle.hostStopDeadline();
                                if (hostStopDeadline == null) {
                                    stop();
                                } else {
                                    Long deadline = hostStopDeadline.get();
                                    if (deadline != null)
                                        lifecycle.stopDeadline().complete(deadline);
                                }
                            }
                            return lifecycle
                                    .stopDeadline()
                                    .thenCompose(
                                            cleanupDeadlineNanos -> {
                                                cancelStartupClaim(completion);
                                                return withinDeadline(
                                                                terminalClaim, cleanupDeadlineNanos)
                                                        .thenCompose(
                                                                token ->
                                                                        startupCancellationCleanup(
                                                                                cleanupDeadlineNanos,
                                                                                token,
                                                                                completion));
                                            });
                        })
                .thenCompose(stage -> stage)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                lifecycle.cleanup().complete(null);
                            } else {
                                if (unwrap(failure) instanceof OwnerLeaseDeadlineExceeded) {
                                    ZLinkTelemetryOwner.log(
                                            telemetryHost,
                                            LOGGER,
                                            Level.WARNING,
                                            () ->
                                                    "location.startup_claim_cleanup_abandoned"
                                                            + " owner="
                                                            + ownerId,
                                            null);
                                }
                                stateLane
                                        .runAsync(
                                                () -> {
                                                    if (ownsStartupCore(completion))
                                                        recordFailureCore(failureMessage(failure));
                                                    return null;
                                                })
                                        .whenComplete(
                                                (recorded, recordingFailure) ->
                                                        lifecycle
                                                                .cleanup()
                                                                .completeExceptionally(
                                                                        unwrap(failure)));
                            }
                        });
        resolveOwnerLeaseClaim(
                        deadlineOf(attempt), claimOperation, completion::isCancelled, discard)
                .handle(
                        (claimed, failure) ->
                                stateLane
                                        .runAsync(
                                                () ->
                                                        installStartupClaimCore(
                                                                completion,
                                                                attempt,
                                                                claimed,
                                                                failure))
                                        .thenCompose(Supplier::get));
    }

    /**
     * Applies the startup claim result to lane state and selects its completion outside the lane.
     */
    private Supplier<CompletionStage<Void>> installStartupClaimCore(
            CompletableFuture<Void> completion,
            Attempt attempt,
            ZLinkOwnerLeaseClaimed claimed,
            Throwable failure) {
        if (!started || !ownsStartupCore(completion) || completion.isCancelled())
            return () -> CompletableFuture.completedFuture(null);
        if (attempt == null) ownerLeaseOperationStartedNanos = monotonicNow.getAsLong();
        Throwable cause = failure == null ? null : unwrap(failure);
        if (cause == null) {
            try {
                installOwnerLeaseCore(attempt, claimed);
            } catch (RuntimeException ended) {
                cause = ended;
            }
        } else if (attempt != null) {
            right.attemptUnresolved(attempt);
            followRightCore();
        }
        if (cause != null) {
            recordFailureCore(failureMessage(cause));
            // A class that the provider cannot load does not appear at the next attempt.
            if (cause instanceof OwnerLeaseClaimRejectedException
                    || cause instanceof ZLinkConfigurationException
                    || cause instanceof LinkageError
                    || cause instanceof ZLinkFrameworkException error
                            && error.kind() == ZLinkFrameworkErrorKind.DATA_LOST) {
                started = false;
                Throwable fatal = cause;
                return () -> {
                    completion.completeExceptionally(fatal);
                    return CompletableFuture.completedFuture(null);
                };
            }
        }
        return () -> completeInitialClaim(completion).thenApply(ignored -> null);
    }

    private CompletionStage<Boolean> completeInitialClaim(CompletableFuture<Void> completion) {
        return stateLane
                .runAsync(
                        () -> {
                            if (!started || completion.isCancelled()) {
                                return false;
                            }
                            startHeartbeatCore();
                            return true;
                        })
                .thenApply(running -> running && completion.complete(null));
    }

    /**
     * Schedules the heartbeat once per start. Scheduling does not wait, so it stays in the turn. A
     * stall that no renewal has followed yet makes it due now (§5.1 rule 4).
     */
    private void startHeartbeatCore() {
        if (!started || (heartbeatTask != null && !heartbeatTask.isDone())) {
            return;
        }
        long now = monotonicNow.getAsLong();
        boolean due =
                right.confirmation()
                        .map(ZLinkExecutionRight.Confirmation::renewalNeeded)
                        .orElse(false);
        long scheduledAt =
                due ? now : ownerLeaseOperationStartedNanos + heartbeatInterval.toNanos();
        CompletableFuture<Void> lifecycle = startupCompletion();
        heartbeatTask =
                heartbeatExecutor.schedule(
                        () -> renewOwnerLeaseOnHeartbeat(lifecycle, scheduledAt),
                        Math.max(0L, scheduledAt - now),
                        TimeUnit.NANOSECONDS);
    }

    private void cancelStartupClaim(CompletableFuture<Void> completion) {
        ScheduledFuture<?> heartbeat =
                inStateLane(
                        () -> {
                            if (!ownsStartupCore(completion)) {
                                return null;
                            }
                            started = false;
                            cancelCommittedCleanup();
                            cancel(judgmentTask);
                            judgmentTask = null;
                            ownerToken = null;
                            publishOwnerAdmissionStateCore();
                            ScheduledFuture<?> current = heartbeatTask;
                            heartbeatTask = null;
                            return current;
                        });
        cancel(heartbeat);
    }

    private CompletionStage<Void> startupCancellationCleanup(
            long deadlineNanos,
            ZLinkLocationOwnerToken claimedToken,
            CompletableFuture<Void> lifecycle) {
        String claimant = ownerId;
        return withinDeadline(
                        () -> stores.ownerLeaseStore().readOwnerLease(claimant), deadlineNanos)
                .thenCompose(
                        result ->
                                stateLane.runAsync(
                                        () -> {
                                            if (result instanceof ZLinkOwnerLeaseFound found
                                                    && claimant.equals(found.token().ownerId())
                                                    && !found.token().equals(ownerToken)
                                                    && (claimedToken != null
                                                            ? claimedToken.equals(found.token())
                                                            : ownsStartupCore(lifecycle))) {
                                                return found.token();
                                            }
                                            return null;
                                        }))
                .thenCompose(
                        token ->
                                token == null
                                        ? CompletableFuture.completedFuture(null)
                                        : withinDeadline(
                                                        () ->
                                                                stores.ownerLeaseStore()
                                                                        .releaseOwnerLease(token),
                                                        deadlineNanos)
                                                .thenApply(ignored -> null));
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        stopLocalWaiters();
        StopState state =
                inStateLane(
                        () -> {
                            started = false;
                            storeHealthSignal = null;
                            cancelCommittedCleanup();
                            cancel(judgmentTask);
                            judgmentTask = null;
                            publishOwnerAdmissionStateCore();
                            ScheduledFuture<?> heartbeat = heartbeatTask;
                            heartbeatTask = null;
                            return new StopState(
                                    false,
                                    heartbeat,
                                    null,
                                    startupLifecycle,
                                    null,
                                    ownerLeaseRecoveryOperation,
                                    isolationCleanup);
                        });
        cancel(state.heartbeat());
        cancel(state.recovery() == null ? null : state.recovery().completion());
        state.isolationCleanup().join();
        heartbeatExecutor.shutdownNow();
        heartbeatExecutor.close();
        failPendingDeadlineCompletions();
        if (stateLaneExecutor != null) {
            stateLane.closeAsync().toCompletableFuture().join();
            stateLaneExecutor.shutdown();
            stateLaneExecutor.close();
        }
        if (renewalCompletionExecutor != null) {
            renewalCompletionExecutor.shutdown();
        }
    }

    private void renewOwnerLeaseOnHeartbeat(CompletableFuture<Void> lifecycle, long scheduledAt) {
        long firedNanos = monotonicNow.getAsLong();
        var renewal =
                composeRenewal(
                                this
                                        .<Supplier<
                                                        CompletionStage<
                                                                Supplier<
                                                                        CompletionStage<Boolean>>>>>
                                                runRenewalInStateLane(
                                                        () -> {
                                                            if (!started
                                                                    || !ownsStartupCore(
                                                                            lifecycle)) {
                                                                return () ->
                                                                        CompletableFuture
                                                                                .completedFuture(
                                                                                        () ->
                                                                                                CompletableFuture
                                                                                                        .completedFuture(
                                                                                                                false));
                                                            }
                                                            heartbeatTask = null;
                                                            ZLinkLocationOwnerToken token =
                                                                    ownerToken;
                                                            return () -> {
                                                                // The sink belongs to the
                                                                // application: time the
                                                                // renewal after it.
                                                                recordLeaseLateness(
                                                                        Duration.ofNanos(
                                                                                Math.max(
                                                                                        0L,
                                                                                        firedNanos
                                                                                                - scheduledAt)));
                                                                return composeRenewal(
                                                                        runRenewalInStateLane(
                                                                                () ->
                                                                                        ownerLeaseRenewalCore(
                                                                                                lifecycle,
                                                                                                token)));
                                                            };
                                                        }))
                        .whenComplete(
                                (ignored, failure) ->
                                        stateLane.tryPost(
                                                () -> {
                                                    if (ownsStartupCore(lifecycle)) {
                                                        startHeartbeatCore();
                                                    }
                                                    return CompletableFuture.completedFuture(null);
                                                }));
        runLeaseWork(renewal);
    }

    private void recordSuccessfulLeaseCore(Instant storeNow) {
        ownerLeaseRenewedAt = storeNow;
        updateStoreError(null);
    }

    private void recordFailureCore(String message) {
        updateStoreError(
                message == null || message.isBlank() ? "owner lease operation failed" : message);
    }

    private void updateStoreError(String error) {
        boolean wasHealthy = lastError == null;
        lastError = error;
        if (wasHealthy != (error == null) && storeHealthSignal != null) storeHealthSignal.run();
    }

    private static void cancel(Future<?> task) {
        if (task != null) {
            task.cancel(false);
        }
    }

    private record PreparedStore(ZLinkStoreId storeId, long epoch) {}

    private record PreparedAttempt(ZLinkStoreId storeId, Attempt attempt) {}

    private record StartState(StartupLifecycle lifecycle, boolean claim, long epoch) {}

    private record StopState(
            boolean shouldStop,
            ScheduledFuture<?> heartbeat,
            ZLinkLocationOwnerToken token,
            StartupLifecycle lifecycle,
            CompletableFuture<Void> completion,
            RecoveryPublication recovery,
            CompletableFuture<Void> isolationCleanup) {}

    record RecoveryPublication(
            ZLinkLocationOwnerToken owner,
            boolean published,
            CompletableFuture<Void> completion,
            CompletableFuture<Void> drained) {}

    private record StartupLifecycle(
            CompletableFuture<Void> completion,
            CompletableFuture<Void> cleanup,
            Supplier<Long> hostStopDeadline,
            CompletableFuture<Long> stopDeadline) {}

    private static final class OwnerLeaseDeadlineExceeded extends TimeoutException {
        OwnerLeaseDeadlineExceeded() {
            super("owner lease operation timed out");
        }
    }

    private static final class OwnerLeaseClaimRejectedException extends IllegalStateException {
        OwnerLeaseClaimRejectedException(String message) {
            super(message);
        }
    }

    private static final class StoreChangedException extends ZLinkFrameworkException {
        private final long storeJoinEpoch;

        StoreChangedException() {
            this(-1L);
        }

        StoreChangedException(long storeJoinEpoch) {
            super(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "The Location Store no longer holds the Store ID this host joined");
            this.storeJoinEpoch = storeJoinEpoch;
        }

        long storeJoinEpoch() {
            return storeJoinEpoch;
        }
    }

    private static String failureMessage(Throwable failure) {
        Throwable current = unwrap(failure);
        String message = current.getMessage();
        return message == null || message.isBlank() ? current.getClass().getSimpleName() : message;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank.");
        }
        return value;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        return value;
    }

    /** Identifies failures caused by closed owner lease admission. */
    public static boolean isExecutionPaused(Throwable failure) {
        return unwrap(failure) instanceof OwnerLeaseAdmissionClosedException;
    }

    private OwnerLeaseAdmissionClosedException ownerLeaseAdmissionClosed() {
        return new OwnerLeaseAdmissionClosedException(
                started
                        ? "The owner lease admission is closed."
                        : "The location runtime is stopping or stopped.");
    }

    private static final class OwnerLeaseAdmissionClosedException extends ZLinkFrameworkException
            implements ZLinkLocationStoreFailure {
        private OwnerLeaseAdmissionClosedException(String message) {
            super(ZLinkFrameworkErrorKind.SHUTTING_DOWN, message);
        }
    }

    private static long saturatingAdd(long left, long right) {
        long result = left + right;
        return ((left ^ result) & (right ^ result)) < 0L ? Long.MAX_VALUE : result;
    }
}
