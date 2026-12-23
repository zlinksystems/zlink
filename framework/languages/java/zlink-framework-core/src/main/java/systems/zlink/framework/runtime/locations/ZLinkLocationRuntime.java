package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectServerDescriptorPublisher.UnconfirmedPublicationException;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseGenerationExhausted;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;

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
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class ZLinkLocationRuntime implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(ZLinkLocationRuntime.class.getName());

    static final LongSupplier SYSTEM_MONOTONIC_NANOS = System::nanoTime;
    private final ZLinkRegisteredLocationStores stores;
    private final String ownerId;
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
    private final Duration ownerLeaseFencingMargin;
    final ScheduledExecutorService heartbeatExecutor;
    final LongSupplier monotonicNow;
    final ZLinkStateLane stateLane;
    private ScheduledFuture<?> heartbeatTask;
    private boolean storeOutageRetention;
    // Also names that lease: an outage compares it with the lease that confirmed an object.
    private volatile Long lastSuccessfulLeaseRequestStartedNanos;
    private volatile StoreOutage outage;
    // Lane-published fast path; deadlines remain owned by the lease/outage policy below.
    private volatile boolean executionOpen;
    private boolean lastNotifiedOwnerAdmissionOpen;
    private final ZLinkStateLane ownerAdmissionNotificationLane = new ZLinkStateLane();
    private final CopyOnWriteArrayList<Consumer<Boolean>> ownerAdmissionListeners =
            new CopyOnWriteArrayList<>();
    private final Map<Object, Execution> executions = new HashMap<>();
    private Set<String> isolatedAuthorities = Set.of();
    private volatile CompletableFuture<Void> isolationCleanup =
            CompletableFuture.completedFuture(null);
    private ScheduledFuture<?> ownerDeadlineTask;
    private StartupLifecycle startupLifecycle;
    private RoutingId nodeRid;
    private volatile boolean started;
    volatile long ownerAdmissionDeadlineNanos;
    // Revocation used to erase the deadline with a zero sentinel. Keep the time for outage capture.
    private volatile boolean ownerAdmissionRevoked = true;
    private String lastError;
    private Instant ownerLeaseRenewedAt;
    private volatile ZLinkLocationOwnerToken ownerToken;
    private volatile ZLinkLocationOwnerToken recoveryPreviousOwnerToken;
    private long ownerLeaseOperationStartedNanos;
    private Function<Boolean, CompletionStage<Void>> ownerLeaseRecoveryListener;
    private Consumer<ZLinkLocationOwnerToken> ownerLeaseEndedListener = ended -> {};
    RecoveryPublication ownerLeaseRecoveryOperation;

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    ZLinkLocationRuntime(
            ZLinkLocationRepository store, Duration ownerLeaseTtl, Duration heartbeatInterval) {
        this(
                ZLinkRegisteredLocationStores.fromUnified(store),
                UUID.randomUUID().toString().replace("-", ""),
                ownerLeaseTtl,
                heartbeatInterval,
                defaultOwnerLeaseRenewTimeout(),
                defaultOwnerLeaseFencingMargin());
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
                heartbeatInterval,
                defaultOwnerLeaseRenewTimeout(),
                defaultOwnerLeaseFencingMargin());
    }

    public ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval) {
        this(
                stores,
                UUID.randomUUID().toString().replace("-", ""),
                ownerLeaseTtl,
                heartbeatInterval,
                defaultOwnerLeaseRenewTimeout(),
                defaultOwnerLeaseFencingMargin());
    }

    public ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout) {
        this(
                stores,
                UUID.randomUUID().toString().replace("-", ""),
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                defaultOwnerLeaseFencingMargin());
    }

    public ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerLeaseFencingMargin) {
        this(
                stores,
                UUID.randomUUID().toString().replace("-", ""),
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                ownerLeaseFencingMargin);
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
                defaultOwnerLeaseRenewTimeout(),
                defaultOwnerLeaseFencingMargin());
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
                defaultOwnerLeaseFencingMargin());
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerLeaseFencingMargin) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                ownerLeaseFencingMargin,
                SYSTEM_MONOTONIC_NANOS);
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerLeaseFencingMargin,
            LongSupplier monotonicNow) {
        this(
                stores,
                UUID.randomUUID().toString().replace("-", ""),
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                ownerLeaseFencingMargin,
                monotonicNow);
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerLeaseFencingMargin,
            LongSupplier monotonicNow) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                ownerLeaseFencingMargin,
                monotonicNow,
                newHeartbeatExecutor());
    }

    private static ScheduledExecutorService newHeartbeatExecutor() {
        return Executors.newSingleThreadScheduledExecutor(
                task -> {
                    Thread thread = new Thread(task, "zlink-location-owner-lease");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerLeaseFencingMargin,
            LongSupplier monotonicNow,
            ScheduledExecutorService heartbeatExecutor) {
        this(
                stores,
                ownerId,
                ownerLeaseTtl,
                heartbeatInterval,
                ownerLeaseRenewTimeout,
                ownerLeaseFencingMargin,
                monotonicNow,
                heartbeatExecutor,
                new ZLinkStateLane());
    }

    ZLinkLocationRuntime(
            ZLinkRegisteredLocationStores stores,
            String ownerId,
            Duration ownerLeaseTtl,
            Duration heartbeatInterval,
            Duration ownerLeaseRenewTimeout,
            Duration ownerLeaseFencingMargin,
            LongSupplier monotonicNow,
            ScheduledExecutorService heartbeatExecutor,
            ZLinkStateLane stateLane) {
        this.stores = Objects.requireNonNull(stores, "stores");
        this.ownerId = requireText(ownerId, "ownerId");
        this.ownerLeaseTtl = requirePositive(ownerLeaseTtl, "ownerLeaseTtl");
        this.heartbeatInterval = requirePositive(heartbeatInterval, "heartbeatInterval");
        this.ownerLeaseRenewTimeout =
                requirePositive(ownerLeaseRenewTimeout, "ownerLeaseRenewTimeout");
        this.ownerLeaseFencingMargin =
                requireNonNegative(ownerLeaseFencingMargin, "ownerLeaseFencingMargin");
        this.monotonicNow = Objects.requireNonNull(monotonicNow, "monotonicNow");
        this.heartbeatExecutor = Objects.requireNonNull(heartbeatExecutor, "heartbeatExecutor");
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
    }

    /** Captures the startup option; runtime policy cannot be changed after startup. */
    public void setStoreOutageRetention(boolean value) {
        inStateLane(
                () -> {
                    if (startupLifecycle != null) {
                        throw new IllegalStateException("StoreOutageRetention is startup-only.");
                    }
                    storeOutageRetention = value;
                    return null;
                });
    }

    /** Lease and outage snapshot for diagnostics; execution consumes the same episode. */
    public OwnerLeaseSnapshot ownerLeaseSnapshot() {
        return inStateLane(
                () ->
                        new OwnerLeaseSnapshot(
                                ownerToken,
                                lastSuccessfulLeaseRequestStartedNanos,
                                outage == null ? null : outage.observedAtNanos,
                                outage == null ? null : outage.cutoffNanos,
                                outage != null && outage.discarded));
    }

    public record OwnerLeaseSnapshot(
            ZLinkLocationOwnerToken token,
            Long lastSuccessfulRequestStartedNanos,
            Long outageObservedAtNanos,
            Long outageCutoffNanos,
            boolean outageDiscarded) {}

    /** A lease can acknowledge an ID only when every matching local discard has completed. */
    private CompletionStage<Void> discardIsolated(Set<String> isolated) {
        return stateLane
                .runAsync(
                        () -> {
                            if (!started)
                                throw new CancellationException("Owner lease lifecycle ended");
                            var previous = isolatedAuthorities;
                            isolatedAuthorities =
                                    isolated.isEmpty()
                                            ? Set.of()
                                            : new java.util.HashSet<>(isolated);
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
                            if (isolated.isEmpty())
                                return CompletableFuture.<Void>completedFuture(null);
                            var pending = new ArrayList<CompletableFuture<Void>>();
                            for (var execution : List.copyOf(executions.values())) {
                                if (execution.key == null || !isolated.contains(execution.key))
                                    continue;
                                // Only the isolation repository may release this raw version.
                                // Normal incarnation cleanup requires a readable authority.
                                execution.confirmed = null;
                                pending.add(execution.discardIsolatedCore());
                            }
                            // Cancel only this lease write. Pending local disposal is not a Store
                            // outage.
                            if (pending.stream().anyMatch(completion -> !completion.isDone()))
                                throw new CancellationException(
                                        "Owner lease write cancelled during isolation disposal");
                            return CompletableFuture.allOf(
                                    pending.toArray(CompletableFuture[]::new));
                        })
                .thenCompose(completion -> completion);
    }

    /** Incarnation execution policy; only this owner interprets the outage and lease deadlines. */
    public final class Execution
            implements AutoCloseable,
                    ZLinkSpotCloseCallAccess.ExecutionPolicy,
                    ZLinkExecutionAvailability {
        private final BooleanSupplier steady;
        private final BooleanSupplier relocating;
        private final Supplier<CompletionStage<Void>> cleanup;
        // A non-null attempt fences this incarnation permanently, including between failed
        // attempts.
        private final AtomicReference<CompletableFuture<Void>> localCompletion =
                new AtomicReference<>();
        private final Supplier<String> authorityKey;
        private volatile String key;
        private final Function<ZLinkAuthoritySnapshot, CompletionStage<Void>> apply;
        private Supplier<String> parent;
        private volatile ZLinkAuthoritySnapshot confirmed;
        private CompletionStage<Void> operation;
        private volatile Runnable resume;

        private Execution(
                Supplier<String> authorityKey,
                BooleanSupplier steady,
                BooleanSupplier relocating,
                Function<ZLinkAuthoritySnapshot, CompletionStage<Void>> apply,
                Supplier<String> parent,
                Supplier<CompletionStage<Void>> cleanup) {
            this.authorityKey = authorityKey;
            this.steady = steady;
            this.relocating = relocating;
            this.apply = apply;
            this.parent = parent;
            this.cleanup = cleanup;
        }

        public CompletionStage<Void> ready() {
            String registeredKey = authorityKey.get();
            ZLinkAuthoritySnapshot before = confirmed;
            return stateLane
                    .runAsync(
                            () -> {
                                if (!discarded()) {
                                    executions.remove(key == null ? this : key, this);
                                    key = registeredKey;
                                    if (key != null && isolatedAuthorities.contains(key)) {
                                        discardCore();
                                        check(true);
                                    }
                                    executions.put(key == null ? this : key, this);
                                }
                                return null;
                            })
                    .thenCompose(
                            ignored ->
                                    registeredKey == null
                                            ? CompletableFuture
                                                    .<ZLinkAuthorityReadResult>completedFuture(null)
                                            : locationStore().read(registeredKey, () -> false))
                    .thenCompose(
                            read ->
                                    stateLane.runAsync(
                                            () -> {
                                                if (!discarded()
                                                        && confirmed == before
                                                        && read
                                                                instanceof
                                                                ZLinkAuthoritySnapshot snapshot)
                                                    confirmed = snapshot;
                                                return null;
                                            }));
        }

        @Override
        public boolean paused() {
            if (!started || discarded()) return false;
            StoreOutage episode = outage;
            Preservation record = episode == null ? null : episode.records.get(this);
            return record != null
                    ? closedForRecoveryCore(episode, record)
                    : !canStartOnOpenLease() && !isOwnerAdmissionOpenCore();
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
            StoreOutage episode = outage;
            boolean retained = retainedIn(episode);
            boolean replaced = application && !retained && ownerReplaced();
            if (!retained && !replaced && !discarded() && canStartOnOpenLease()) return;
            if (!started)
                throw systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Location runtime is stopped.");
            // A relocated object reopens here, so its replaced token is judged here (§5.1). The
            // outage is read again because it retains an object before the token changes.
            if (discarded()
                    || (retained && (episode.discarded || cutoffReached(episode)))
                    || (replaced && settled() && !retainedIn(outage))) {
                discard();
                throw systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        "The resolved owner no longer owns this incarnation.");
            }
            if (!application) return;
            if (paused()) throw ownerLeaseAdmissionClosed();
            // Before T an outage keeps a retained object running without host admission (§5.1).
            if (isOwnerAdmissionOpenCore() || retained) return;
            throw ownerLeaseAdmissionClosed();
        }

        private boolean retainedIn(StoreOutage episode) {
            return episode != null && episode.records.containsKey(this);
        }

        /** The recorded authority names an owner token that this host replaced. */
        private boolean ownerReplaced() {
            var recorded = confirmed;
            var active = ownerToken;
            return recorded != null
                    && active != null
                    && recorded.ownerLeaseGeneration() != active.leaseGeneration()
                    && recorded.ownerId().equals(active.ownerId());
        }

        /** Not being created, moved, relocated or closed by its own lifecycle. */
        private boolean settled() {
            return steady.getAsBoolean() && !relocating.getAsBoolean();
        }

        private boolean canStartOnOpenLease() {
            if (!executionOpen) return false;
            if (!ownerAdmissionRevoked) return true;
            var snapshot = confirmed;
            var active = ownerToken;
            return recoveryPreviousOwnerToken != null
                    && snapshot != null
                    && active != null
                    && snapshot.ownerLeaseGeneration() == active.leaseGeneration()
                    && snapshot.ownerId().equals(active.ownerId())
                    && active == ownerToken;
        }

        /** Definitive stale/fence results and the outage latch share this terminal path. */
        public void discard() {
            discardCore();
        }

        public CompletionStage<Void> discardAsync() {
            return discardCore();
        }

        private CompletionStage<Void> discardCore() {
            // After stop or close, host shutdown owns the remaining object cleanup; check() keeps
            // answering SHUTTING_DOWN and the cleanup record stays untouched.
            var current = localCompletion.get();
            if (current != null) return current;
            if (!started) return CompletableFuture.completedFuture(null);
            var attempt = new CompletableFuture<Void>();
            current = localCompletion.compareAndExchange(null, attempt);
            if (current != null) return current;
            String parentKey = parent.get();
            parent = () -> parentKey;
            onStateLane(this::recordDiscardCore);
            resumeCore();
            return runLocalCleanup(attempt);
        }

        private void recordDiscardCore() {
            executions.remove(key == null ? this : key, this);
            executions.put(this, this);
            leaveOutageCore("preserved incarnation discarded");
        }

        /**
         * An object that ended leaves the outage at once. Its Store cleanup continues from {@link
         * #executions}, so it does not hold the other objects of this host (§5.1).
         */
        private void leaveOutageCore(String reason) {
            StoreOutage episode = outage;
            if (episode == null) return;
            episode.resolved.remove(this);
            Preservation record = episode.records.remove(this);
            if (record == null) return;
            record.resumed.completeExceptionally(new CancellationException(reason));
            finishRecoveryCore(episode);
        }

        private void onStateLane(Runnable work) {
            if (ZLinkStateLane.current() == stateLane) work.run();
            else
                stateLane.runAsync(
                        () -> {
                            work.run();
                            return null;
                        });
        }

        private boolean discarded() {
            return localCompletion.get() != null;
        }

        private CompletableFuture<Void> discardIsolatedCore() {
            var previous = localCompletion.get();
            if (previous == null) return discardCore().toCompletableFuture();
            if (!previous.isCompletedExceptionally()) return previous;
            // Only a later isolation scan may repeat failed disposal. Admission stays closed.
            var attempt = new CompletableFuture<Void>();
            localCompletion.set(attempt);
            return runLocalCleanup(attempt);
        }

        private CompletableFuture<Void> runLocalCleanup(CompletableFuture<Void> attempt) {
            systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromStageSupplier(cleanup)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) attempt.complete(null);
                                else attempt.completeExceptionally(unwrap(failure));
                            });
            return attempt;
        }

        @Override
        public void close() {
            onStateLane(this::closeCore);
        }

        private void closeCore() {
            if (discarded()) return;
            executions.remove(key == null ? this : key, this);
            confirmed = null;
            leaveOutageCore("incarnation closed");
        }
    }

    public Execution execution(BooleanSupplier steady, Runnable cleanup) {
        return execution(
                (String) null,
                steady,
                ignored -> CompletableFuture.completedFuture(null),
                () -> null,
                cleanup);
    }

    public Execution execution(
            String key,
            BooleanSupplier steady,
            Function<ZLinkAuthoritySnapshot, CompletionStage<Void>> apply,
            Supplier<String> parent,
            Runnable cleanup) {
        return execution(() -> key, steady, apply, parent, cleanup);
    }

    public Execution execution(
            Supplier<String> authorityKey,
            BooleanSupplier steady,
            Function<ZLinkAuthoritySnapshot, CompletionStage<Void>> apply,
            Supplier<String> parent,
            Runnable cleanup) {
        return executionAsync(
                authorityKey,
                steady,
                apply,
                parent,
                () ->
                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromRunnable(
                                cleanup));
    }

    public Execution executionAsync(
            Supplier<String> authorityKey,
            BooleanSupplier steady,
            Function<ZLinkAuthoritySnapshot, CompletionStage<Void>> apply,
            Supplier<String> parent,
            Supplier<CompletionStage<Void>> cleanup) {
        return executionAsync(authorityKey, steady, () -> false, apply, parent, cleanup);
    }

    /** {@code relocating} reports a relocation of this object that still runs on this host. */
    public Execution executionAsync(
            Supplier<String> authorityKey,
            BooleanSupplier steady,
            BooleanSupplier relocating,
            Function<ZLinkAuthoritySnapshot, CompletionStage<Void>> apply,
            Supplier<String> parent,
            Supplier<CompletionStage<Void>> cleanup) {
        return new Execution(
                Objects.requireNonNull(authorityKey),
                Objects.requireNonNull(steady),
                Objects.requireNonNull(relocating),
                Objects.requireNonNull(apply),
                Objects.requireNonNull(parent),
                Objects.requireNonNull(cleanup));
    }

    /**
     * Records the authority that a confirmed write of this host left in the Store. Recovery
     * compares the Store with this record (Location runtime §5.1), so every writer calls this for a
     * tracked object, also during an outage, and waits for it before its next write to the same
     * object. The StoreVersion is opaque and cannot order two writes; the generations reject
     * another incarnation or an earlier owner. The payload is decoded only for a tracked object.
     */
    public CompletionStage<Void> recordAuthorityWrite(
            String key, Supplier<ZLinkAuthoritySnapshot> write) {
        return stateLane.runAsync(
                () -> {
                    Execution execution = executions.get(key);
                    if (execution == null || execution.discarded()) return null;
                    ZLinkAuthoritySnapshot written = write.get();
                    ZLinkAuthoritySnapshot recorded = execution.confirmed;
                    if (recorded == null
                            || recorded.objectGeneration() == written.objectGeneration()
                                    && recorded.authorityOwnerGeneration()
                                            <= written.authorityOwnerGeneration())
                        execution.confirmed = written;
                    return null;
                });
    }

    private static final class Preservation {
        final Execution execution;
        // The request start of the last lease under which the gate of this object was open. A later
        // lease has to confirm the object.
        final long leaseNanos;
        final CompletableFuture<Void> resumed = new CompletableFuture<>();

        Preservation(Execution execution, long leaseNanos) {
            this.execution = execution;
            this.leaseNanos = leaseNanos;
        }
    }

    private static final class StoreOutage {
        final ZLinkLocationOwnerToken token;
        final long observedAtNanos;
        // T of §5.1. A successful renewal of the same token measures it again.
        volatile long cutoffNanos;
        // The last lease whose admission deadline passed (§5.1). A later lease confirms the objects
        // that no lease after this one left open behind a closed gate.
        volatile Long expiredLeaseNanos;
        volatile boolean discarded;
        // This owner index is the sole retention/recovery decision record read by each gate.
        final java.util.Map<Execution, Preservation> records = new ConcurrentHashMap<>();
        // Retained objects that need no more confirmation of this token. When the token is replaced
        // during this outage, recovery has to rebind them as well.
        final Set<Execution> resolved = new java.util.HashSet<>();
        // A lease succeeded after the failure that began this outage.
        boolean leaseReturned;
        CompletableFuture<Void> recovery;
        final Map<ZLinkMeshNodeDescriptorKey, DescriptorPublication> descriptors =
                new ConcurrentHashMap<>();

        StoreOutage(ZLinkLocationOwnerToken token, long observedAtNanos, long cutoffNanos) {
            this.token = token;
            this.observedAtNanos = observedAtNanos;
            this.cutoffNanos = cutoffNanos;
        }
    }

    private void observeStoreCommunicationFailureCore(Throwable failure) {
        if (unwrap(failure) instanceof CancellationException) return;
        setExecutionOpenCore(false);
        if (!started || lastSuccessfulLeaseRequestStartedNanos == null) return;
        StoreOutage previous = outage;
        boolean unfinished = previous != null && !previous.discarded;
        // §5.1: a failure is a new outage once the token of the previous one was renewed. A new
        // token keeps the outage, and with it the original T, until every object is confirmed.
        if (unfinished && !(previous.leaseReturned && Objects.equals(previous.token, ownerToken)))
            return;
        StoreOutage episode =
                new StoreOutage(ownerToken, monotonicNow.getAsLong(), retentionCutoffCore());
        if (unfinished) carryUnconfirmedCore(previous, episode);
        for (Execution execution : executions.values()) {
            if (!execution.discarded()
                    && !execution.retainedIn(episode)
                    && execution.steady.getAsBoolean())
                episode.records.put(
                        execution,
                        new Preservation(execution, lastSuccessfulLeaseRequestStartedNanos));
        }
        outage = episode;
        // The attempts of the previous outage settle no object of this one.
        if (unfinished)
            for (Preservation record : previous.records.values()) record.resumed.cancel(false);
        latchOutageCore(episode);
        scheduleOwnerDeadlinesCore();
    }

    /**
     * §5.1: an object that the previous outage did not confirm still needs that confirmation. An
     * open gate stays open until T of the new outage; a closed one waits for the confirmation.
     */
    private void carryUnconfirmedCore(StoreOutage previous, StoreOutage episode) {
        for (Preservation record : previous.records.values()) {
            episode.records.put(
                    record.execution,
                    new Preservation(
                            record.execution,
                            closedForRecoveryCore(previous, record)
                                    ? record.leaseNanos
                                    : lastSuccessfulLeaseRequestStartedNanos));
            // An attempt from before this failure must not hold back the next one.
            record.execution.operation = null;
        }
        episode.expiredLeaseNanos = previous.expiredLeaseNanos;
    }

    /**
     * §5.1: an object that was moving when the outage began is not retained. Once it settled on
     * this host, the next renewal of the same token confirms it like the retained ones.
     */
    private void confirmSettledCore(StoreOutage episode, long previousLeaseNanos) {
        for (Execution execution : executions.values()) {
            // Without a recorded authority the object is still being created.
            if (execution.confirmed != null
                    && !execution.discarded()
                    && !execution.retainedIn(episode)
                    && !episode.resolved.contains(execution)
                    && execution.settled())
                episode.records.put(execution, new Preservation(execution, previousLeaseNanos));
        }
    }

    /** T of §5.1, measured from the start of the last successful renewal or claim request. */
    private long retentionCutoffCore() {
        return storeOutageRetention
                ? saturatingAdd(
                        lastSuccessfulLeaseRequestStartedNanos,
                        ownerLeaseTtl.plus(ownerLeaseFencingMargin.multipliedBy(2)).toNanos())
                : ownerAdmissionDeadlineNanos;
    }

    /**
     * Location runtime §5 and §5.1: the admission deadline and the retention cutoff T are recorded
     * when they arrive, by one task at the earlier of the two. Execution checks read the recorded
     * state and never read the clock on a turn.
     */
    private void scheduleOwnerDeadlinesCore() {
        cancel(ownerDeadlineTask);
        ownerDeadlineTask = null;
        if (!started) return;
        StoreOutage episode = outage;
        boolean cutoff = episode != null && !episode.discarded;
        // The admission deadline still has something to close or to record.
        boolean admission =
                ownerAdmissionDeadlineNanos != 0L
                        && (executionOpen
                                || lastNotifiedOwnerAdmissionOpen
                                || cutoff
                                        && !lastSuccessfulLeaseRequestStartedNanos.equals(
                                                episode.expiredLeaseNanos));
        if (!admission && !cutoff) return;
        long now = monotonicNow.getAsLong();
        long delay = admission ? ownerAdmissionDeadlineNanos - now : Long.MAX_VALUE;
        if (cutoff) delay = Math.min(delay, episode.cutoffNanos - now);
        ownerDeadlineTask =
                heartbeatExecutor.schedule(
                        () ->
                                stateLane.runAsync(
                                        () -> {
                                            ownerDeadlineCore();
                                            return null;
                                        }),
                        Math.max(0L, delay),
                        TimeUnit.NANOSECONDS);
    }

    void ownerDeadlineCore() {
        StoreOutage episode = outage;
        if (episode != null) latchOutageCore(episode);
        // The deadline only closes admission; reopening belongs to a successful lease.
        if (!ownerLeaseWithinDeadlineCore()) {
            if (episode != null) episode.expiredLeaseNanos = lastSuccessfulLeaseRequestStartedNanos;
            setExecutionOpenCore(false);
        }
        scheduleOwnerDeadlinesCore();
    }

    private boolean cutoffReached(StoreOutage episode) {
        return monotonicNow.getAsLong() - episode.cutoffNanos >= 0L;
    }

    private boolean latchOutageCore(StoreOutage episode) {
        if (!episode.discarded && cutoffReached(episode)) {
            discardOutageCore(episode);
        }
        if (episode.discarded) {
            setExecutionOpenCore(ownerLeaseWithinDeadlineCore());
            scheduleOwnerDeadlinesCore();
        }
        return episode.discarded;
    }

    private void discardOutageCore(StoreOutage episode) {
        if (episode.discarded) return;
        episode.discarded = true;
        for (Preservation record : episode.records.values()) record.execution.discardCore();
    }

    private void cancelOutageCore() {
        StoreOutage episode = outage;
        cancel(ownerDeadlineTask);
        ownerDeadlineTask = null;
        if (episode == null) return;
        setExecutionOpenCore(false);
        outage = null;
        episode.discarded = true;
        for (Preservation record : episode.records.values()) record.resumed.cancel(false);
        episode.records.clear();
    }

    private boolean discardChangedOwnerLeaseCore(
            StoreOutage episode,
            ZLinkLocationOwnerToken expected,
            ZLinkOwnerLeaseReadResult exact) {
        if (!(exact instanceof ZLinkOwnerLeaseFound found) || expected.equals(found.token()))
            return false;
        ownerAdmissionRevoked = true;
        setExecutionOpenCore(false);
        discardOutageCore(episode);
        return true;
    }

    private void observeSuccessfulLeaseCore(
            long operationStartedNanos, boolean renewal, StoreOutage requestedOutage) {
        StoreOutage episode = outage;
        if (episode != null) {
            // A discarded outage retains nothing, so any successful renewal ends it.
            boolean discarded = latchOutageCore(episode);
            if (!renewal
                    || !discarded
                            && (episode != requestedOutage
                                    || !Objects.equals(episode.token, ownerToken)
                                    || operationStartedNanos < episode.observedAtNanos
                                    || !episode.records.isEmpty())) return;
            outage = null;
        }
        setExecutionOpenCore(ownerLeaseWithinDeadlineCore());
        scheduleOwnerDeadlinesCore();
    }

    private <T> CompletionStage<T> observeLeaseOperation(Supplier<CompletionStage<T>> operation) {
        CompletionStage<T> request;
        try {
            request = operation.get();
        } catch (RuntimeException failure) {
            stateLane.runAsync(
                    () -> {
                        observeStoreCommunicationFailureCore(failure);
                        return null;
                    });
            throw failure;
        }
        return request.handle(
                        (result, failure) -> {
                            if (failure == null) return CompletableFuture.completedFuture(result);
                            return stateLane.<T>runAsync(
                                    () -> {
                                        observeStoreCommunicationFailureCore(failure);
                                        throw new CompletionException(unwrap(failure));
                                    });
                        })
                .thenCompose(stage -> stage);
    }

    public String ownerId() {
        return ownerId;
    }

    ZLinkLocationOwnerToken ownerTokenSnapshot() {
        return inStateLane(
                () -> {
                    ensureOwnerAdmissionOpenCore();
                    return ownerToken;
                });
    }

    public ZLinkLocationOwnerToken currentOwnerToken() {
        return ownerTokenSnapshot();
    }

    public ZLinkLocationOwnerToken descriptorPublicationOwnerToken() {
        return inStateLane(
                () -> {
                    if (!ownerLeaseWithinDeadlineCore()) throw ownerLeaseAdmissionClosed();
                    return ownerToken;
                });
    }

    /**
     * The owner token a new Store change may carry. It is empty once the local admission deadline
     * has passed: accepted work may still finish and clean up, but an expired owner makes no new
     * Store change (Location runtime §5).
     */
    public Optional<ZLinkLocationOwnerToken> admittedOwnerToken() {
        return inStateLane(this::admittedOwnerTokenCore);
    }

    /**
     * The owner admission deadline as wall time, matching the Instant deadlines of relocation
     * settlement. It adds the remaining monotonic time to the current wall clock, so a wall-clock
     * jump after this call moves the returned deadline by the same amount.
     */
    Optional<Instant> ownerAdmissionDeadline(ZLinkLocationOwnerToken owner) {
        return inStateLane(
                () ->
                        !owner.equals(ownerToken) || ownerAdmissionDeadlineNanos == 0L
                                ? Optional.empty()
                                : Optional.of(
                                        Instant.now()
                                                .plusNanos(
                                                        ownerAdmissionDeadlineNanos
                                                                - monotonicNow.getAsLong())));
    }

    public boolean acceptsSessionOwnerLease(
            String ownerId, long currentGeneration, long generation) {
        var current = ownerToken;
        var previous = recoveryPreviousOwnerToken;
        return started
                && current != null
                && !ownerAdmissionRevoked
                && ownerAdmissionDeadlineNanos != 0L
                && current.ownerId().equals(ownerId)
                && current.leaseGeneration() == currentGeneration
                && (currentGeneration == generation
                        || previous != null
                                && previous.ownerId().equals(ownerId)
                                && previous.leaseGeneration() == generation)
                && monotonicNow.getAsLong()
                                - saturatingAdd(
                                        ownerAdmissionDeadlineNanos,
                                        ownerLeaseFencingMargin.toNanos())
                        < 0L
                && current == ownerToken;
    }

    public ZLinkLocationOwnerToken recoveryPreviousOwnerToken() {
        return inStateLane(() -> recoveryPreviousOwnerToken);
    }

    /**
     * Registers owner-scoped work after each successful renewal. True permits skipping publication
     * when admission was already open; false starts or continues unfinished owner recovery.
     */
    public void setOwnerLeaseRecoveryListener(Function<Boolean, CompletionStage<Void>> listener) {
        inStateLane(
                () -> {
                    ownerLeaseRecoveryListener = listener;
                    return null;
                });
    }

    /** Reports an owner token of this host that a new claim replaced, before the new one admits. */
    public void setOwnerLeaseEndedListener(Consumer<ZLinkLocationOwnerToken> listener) {
        inStateLane(
                () -> {
                    ownerLeaseEndedListener = Objects.requireNonNull(listener, "listener");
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
        return inStateLane(this::isOwnerAdmissionOpenCore);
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
                    ownerAdmissionListeners.add(guarded);
                    boolean currentOpen = isOwnerAdmissionOpenCore();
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

    private void setExecutionOpenCore(boolean open) {
        this.executionOpen = open;
        publishOwnerAdmissionStateCore();
    }

    /** Reports owner admission (§5), which one failed renewal or object recovery does not close. */
    private void publishOwnerAdmissionStateCore() {
        boolean open = isOwnerAdmissionOpenCore();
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
        ensureOwnerAdmissionOpenCore();
        StoreOutage episode = outage;
        if (episode == null || episode.expiredLeaseNanos == null) return;
        for (Preservation record : episode.records.values())
            if (closedForRecoveryCore(episode, record)) throw ownerLeaseAdmissionClosed();
    }

    /**
     * §5.1: an object that awaits confirmation by a later lease is closed only when the admission
     * deadline of the last lease that left it open, or of a later one, passed, or the Store refused
     * the token. Until then no other host can own it.
     */
    private boolean closedForRecoveryCore(StoreOutage episode, Preservation record) {
        Long expired = episode.expiredLeaseNanos;
        return !episode.discarded
                && record.leaseNanos != lastSuccessfulLeaseRequestStartedNanos
                && (ownerAdmissionRevoked || expired != null && expired - record.leaseNanos >= 0L);
    }

    public String lastError() {
        return inStateLane(() -> lastError);
    }

    public Instant ownerLeaseRenewedAt() {
        return inStateLane(() -> ownerLeaseRenewedAt);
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
                                return new StartState(startupLifecycle, false);
                            }
                            started = true;
                            ownerLeaseRecoveryOperation = null;
                            this.nodeRid = nodeRid;
                            startupLifecycle =
                                    new StartupLifecycle(
                                            new CompletableFuture<>(),
                                            new CompletableFuture<>(),
                                            hostStopDeadline,
                                            new CompletableFuture<>());
                            return new StartState(startupLifecycle, true);
                        });
        if (state.claim()) {
            StartupLifecycle lifecycle = state.lifecycle();
            stores.unifiedStore()
                    .convertStoreFormat(lifecycle.completion()::isCancelled)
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
                                                                    failure,
                                                                    monotonicNow.getAsLong()))
                                            .thenCompose(Supplier::get);
                                }
                            });
        }
        return state.lifecycle().completion();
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
        StopState state =
                inStateLane(
                        () -> {
                            boolean shouldStop = started;
                            started = false;
                            cancelOutageCore();
                            ScheduledFuture<?> heartbeat = heartbeatTask;
                            heartbeatTask = null;
                            StartupLifecycle lifecycle = startupLifecycle;
                            CompletableFuture<Void> completion =
                                    lifecycle == null ? null : lifecycle.cleanup();
                            ZLinkLocationOwnerToken token =
                                    shouldStop
                                                    && startupCompletion().isDone()
                                                    && !startupCompletion()
                                                            .isCompletedExceptionally()
                                            ? admittedOwnerTokenCore().orElse(null)
                                            : null;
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
                                                                                ownerAdmissionRevoked =
                                                                                        true;
                                                                                setExecutionOpenCore(
                                                                                        false);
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
                                                                                "host shutdown deadline expired"));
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
        return stateLane
                .runAsync(() -> ownerLeaseRenewalCore(startupCompletion()))
                .thenCompose(Supplier::get)
                .thenCompose(Supplier::get);
    }

    private Supplier<CompletionStage<Supplier<CompletionStage<Boolean>>>> ownerLeaseRenewalCore(
            CompletableFuture<Void> lifecycle) {
        RenewState state = new RenewState(nodeRid, ownerToken, outage);
        return () -> {
            if (state.nodeRid() == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "Location runtime must be started before renewing its owner lease."));
            }
            return reportRenewalFailure(
                            renewOwnerLease(state, lifecycle),
                            lifecycle,
                            () -> CompletableFuture.completedFuture(false))
                    .thenApply(
                            continuation ->
                                    () ->
                                            reportRenewalFailure(
                                                    continuation.get(), lifecycle, false));
        };
    }

    /** Completes after renewal adjudication; the continuation owns recovery and cleanup. */
    private CompletionStage<Supplier<CompletionStage<Boolean>>> renewOwnerLease(
            RenewState state, CompletableFuture<Void> lifecycle) {
        ZLinkLocationOwnerToken token = state.token();
        if (token == null) {
            return stores.unifiedStore()
                    .convertStoreFormat(lifecycle::isCancelled)
                    .thenCompose(ignored -> claimOwnerLease(lifecycle))
                    .thenApply(
                            ignored ->
                                    () ->
                                            republishAfterOwnerLeaseRecovery(() -> lifecycle, false)
                                                    .thenApply(recovered -> true));
        }
        long operationStartedNanos = monotonicNow.getAsLong();
        CompletionStage<Supplier<CompletionStage<Boolean>>> renewal =
                observeLeaseOperation(
                                () ->
                                        withinDeadline(
                                                () ->
                                                        stores.ownerLeaseStore()
                                                                .renewOwnerLease(
                                                                        token,
                                                                        ownerLeaseTtl,
                                                                        this::discardIsolated),
                                                saturatingAdd(
                                                        operationStartedNanos,
                                                        ownerLeaseRenewTimeout.toNanos())))
                        .handle(
                                (result, failure) ->
                                        stateLane.<Supplier<CompletionStage<Boolean>>>runAsync(
                                                () -> {
                                                    if (!started
                                                            || !ownsStartupCore(lifecycle)
                                                            || !token.equals(ownerToken)) {
                                                        return () ->
                                                                CompletableFuture.completedFuture(
                                                                        false);
                                                    }
                                                    ownerLeaseOperationStartedNanos =
                                                            operationStartedNanos;
                                                    if (failure != null) {
                                                        recordRenewalFailureCore(
                                                                failureMessage(failure));
                                                        return () ->
                                                                CompletableFuture.completedFuture(
                                                                        false);
                                                    }
                                                    if (result
                                                            instanceof
                                                            systems.zlink.framework.runtime.internal
                                                                            .locations
                                                                            .ZLinkOwnerLeaseRenewed
                                                                    renewed) {
                                                        // A pre-outage response cannot establish
                                                        // recovery of this episode.
                                                        if (outage != null
                                                                && state.outage() != outage)
                                                            return () ->
                                                                    CompletableFuture
                                                                            .completedFuture(false);
                                                        boolean admissionWasOpen =
                                                                isOwnerAdmissionOpenCore();
                                                        recordSuccessfulLeaseCore(
                                                                renewed.leaseExpiresAt(),
                                                                renewed.storeNow(),
                                                                operationStartedNanos,
                                                                true);
                                                        observeSuccessfulLeaseCore(
                                                                operationStartedNanos,
                                                                true,
                                                                state.outage());
                                                        var recovery =
                                                                prepareRecoveryCore(
                                                                        lifecycle,
                                                                        admissionWasOpen);
                                                        return () ->
                                                                recovery.get()
                                                                        .thenApply(
                                                                                ignored -> {
                                                                                    if (!admissionWasOpen)
                                                                                        executions
                                                                                                .values()
                                                                                                .forEach(
                                                                                                        Execution
                                                                                                                ::resumeCore);
                                                                                    return true;
                                                                                });
                                                    }
                                                    recordRenewalFailureCore(
                                                            "owner lease renewal was stale");
                                                    // §5: a refused token closes the host before
                                                    // its deadline.
                                                    ownerAdmissionRevoked = true;
                                                    setExecutionOpenCore(false);
                                                    if (outage != null) {
                                                        StoreOutage episode = outage;
                                                        long reclaimAfter =
                                                                ownerLeaseReclaimAfterCore();
                                                        return () ->
                                                                reclaimExpiredOwnerLease(
                                                                        token,
                                                                        episode,
                                                                        reclaimAfter,
                                                                        lifecycle);
                                                    }
                                                    for (Execution execution :
                                                            List.copyOf(executions.values()))
                                                        execution.discardCore();
                                                    return () ->
                                                            claimOwnerLease(lifecycle)
                                                                    .thenCompose(
                                                                            ignored ->
                                                                                    recoverAfterOwnerLease(
                                                                                            lifecycle,
                                                                                            false))
                                                                    .thenApply(ignored -> true);
                                                }))
                        .thenCompose(stage -> stage);
        return renewal;
    }

    private long ownerLeaseReclaimAfterCore() {
        // Admission is lease lifetime minus margin; reclaim needs lifetime plus margin.
        return saturatingAdd(
                ownerAdmissionDeadlineNanos, ownerLeaseFencingMargin.multipliedBy(2).toNanos());
    }

    private CompletionStage<Boolean> reclaimExpiredOwnerLease(
            ZLinkLocationOwnerToken token,
            StoreOutage episode,
            long reclaimAfter,
            CompletableFuture<Void> lifecycle) {
        if (monotonicNow.getAsLong() - reclaimAfter < 0L)
            return CompletableFuture.completedFuture(false);
        long deadline = saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos());
        return observeLeaseOperation(
                        () ->
                                withinDeadline(
                                        () -> stores.ownerLeaseStore().readOwnerLease(ownerId),
                                        deadline))
                .thenCompose(
                        exact ->
                                stateLane.<Supplier<CompletionStage<Boolean>>>runAsync(
                                        () -> {
                                            if (!started
                                                    || !ownsStartupCore(lifecycle)
                                                    || !token.equals(ownerToken)
                                                    || outage != episode)
                                                return () ->
                                                        CompletableFuture.completedFuture(false);
                                            if (discardChangedOwnerLeaseCore(episode, token, exact))
                                                return () ->
                                                        CompletableFuture.completedFuture(false);
                                            // A concurrent successful renew may have extended this
                                            // token while the read was pending.
                                            if (monotonicNow.getAsLong()
                                                            - ownerLeaseReclaimAfterCore()
                                                    < 0L)
                                                return () ->
                                                        CompletableFuture.completedFuture(false);
                                            boolean expired =
                                                    exact instanceof ZLinkOwnerLeaseMissing
                                                            || exact
                                                                            instanceof
                                                                            ZLinkOwnerLeaseFound
                                                                                    found
                                                                    && !found.leaseExpiresAt()
                                                                            .isAfter(
                                                                                    found
                                                                                            .storeNow());
                                            if (!expired)
                                                return () ->
                                                        CompletableFuture.completedFuture(false);
                                            discardEndedOwnerCore(episode);
                                            return () ->
                                                    claimOwnerLease(lifecycle, deadline)
                                                            .thenCompose(
                                                                    ignored ->
                                                                            recoverAfterOwnerLease(
                                                                                    lifecycle,
                                                                                    false))
                                                            .thenApply(ignored -> true);
                                        }))
                .thenCompose(Supplier::get);
    }

    /**
     * §5.1: the owner token ended. Every record of this host names it, so only the objects that
     * recovery rebinds to the next token stay. Runs in the lane turn that precedes the claim.
     */
    private void discardEndedOwnerCore(StoreOutage episode) {
        if (!episode.discarded) {
            for (Execution execution : episode.resolved)
                if (execution.key != null)
                    episode.records.putIfAbsent(
                            execution,
                            new Preservation(execution, lastSuccessfulLeaseRequestStartedNanos));
            episode.resolved.clear();
            // An attempt of the ended token decides nothing and must not hold back the next one.
            episode.recovery = null;
            for (Execution execution : episode.records.keySet()) execution.operation = null;
        }
        discardUnretainedCore(execution -> execution.key != null);
    }

    /**
     * Discards the selected objects that this outage does not retain. An object that is created,
     * moved, relocated or closed right now, and a member of such a Spot, stays with that lifecycle;
     * {@link Execution#check} and the next renewal judge it again.
     */
    private void discardUnretainedCore(Predicate<Execution> selected) {
        StoreOutage episode = outage;
        List<Execution> lost =
                executions.values().stream()
                        .filter(
                                execution ->
                                        !execution.discarded()
                                                && selected.test(execution)
                                                && !execution.retainedIn(episode)
                                                && execution.settled())
                        .filter(
                                execution -> {
                                    String parentKey = execution.parent.get();
                                    Execution parent =
                                            parentKey == null ? null : executions.get(parentKey);
                                    return parent == null || parent.settled();
                                })
                        .toList();
        lost.forEach(Execution::discardCore);
    }

    private CompletionStage<Void> recoverAfterOwnerLease(
            CompletableFuture<Void> lifecycle, boolean admissionWasOpen) {
        return stateLane
                .runAsync(() -> prepareRecoveryCore(lifecycle, admissionWasOpen))
                .thenCompose(Supplier::get);
    }

    private Supplier<CompletionStage<Void>> prepareRecoveryCore(
            CompletableFuture<Void> lifecycle, boolean admissionWasOpen) {
        discardUnretainedCore(Execution::ownerReplaced);
        var discarded = executions.values().stream().filter(Execution::discarded).toList();
        var recovery = prepareOutageRecoveryCore(lifecycle, admissionWasOpen);
        if (started
                && ownsStartupCore(lifecycle)
                && !isolatedAuthorities.isEmpty()
                && isolationCleanup.isDone())
            cleanupIsolationInBackground(isolatedAuthorities, startupLifecycle.stopDeadline());
        if (discarded.isEmpty()) return recovery;
        ZLinkLocationOwnerToken owner = ownerToken;
        return () -> {
            var attempts = new ArrayList<CompletableFuture<Void>>();
            for (Execution execution : discarded)
                attempts.add(cleanupExecution(execution, owner).toCompletableFuture());
            attempts.add(recovery.get().toCompletableFuture());
            return CompletableFuture.allOf(attempts.toArray(CompletableFuture[]::new));
        };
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
                                    .cleanupIsolation(
                                            key,
                                            ownerLeaseTtl.plus(heartbeatInterval),
                                            () -> !started || stopDeadline.isDone())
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
                                                        "location.authority_isolation_cleanup_failed keys="
                                                                + String.join(",", keys)
                                                                        .replace("\0", "\\0"),
                                                unwrap(failure));
                                    return null;
                                });
    }

    private Supplier<CompletionStage<Void>> prepareOutageRecoveryCore(
            CompletableFuture<Void> lifecycle, boolean admissionWasOpen) {
        StoreOutage episode = outage;
        if (episode == null)
            return () -> republishAfterOwnerLeaseRecovery(() -> lifecycle, admissionWasOpen);
        if (episode.recovery != null) {
            var running = episode.recovery;
            return () -> running;
        }
        var completion = new CompletableFuture<Void>();
        episode.recovery = completion;
        episode.leaseReturned = true;
        var pending = List.copyOf(episode.records.values());
        ZLinkLocationOwnerToken owner = ownerToken;
        boolean sameToken = owner.equals(episode.token);
        return () -> {
            var publication = new CompletableFuture<Void>();
            republishAfterOwnerLeaseRecovery(
                            () -> lifecycle,
                            sameToken && admissionWasOpen,
                            () ->
                                    launchRecovery(
                                            episode,
                                            pending,
                                            owner,
                                            sameToken,
                                            publication,
                                            completion))
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) publication.complete(null);
                                else publication.completeExceptionally(unwrap(failure));
                            });
            return completion;
        };
    }

    private void launchRecovery(
            StoreOutage episode,
            List<Preservation> pending,
            ZLinkLocationOwnerToken owner,
            boolean sameToken,
            CompletionStage<Void> publication,
            CompletableFuture<Void> completion) {
        var descriptors =
                new HashMap<String, CompletionStage<Map<RoutingId, ZLinkMeshNodeDescriptor>>>();
        var attempts = new ArrayList<CompletableFuture<Void>>();
        for (Preservation record : pending) {
            CompletionStage<Void> descriptor = publication;
            CompletionStage<Void> submitted = CompletableFuture.completedFuture(null);
            var preserved = record.execution.confirmed;
            if (!sameToken && preserved != null) {
                DescriptorPublication own =
                        episode.descriptors.get(preserved.allocation().descriptor());
                if (own != null) {
                    descriptor = own.confirmed();
                    submitted = own.submitted();
                }
            }
            if (sameToken && preserved != null) {
                String mesh = preserved.allocation().descriptor().meshName();
                descriptor =
                        descriptors
                                .computeIfAbsent(mesh, this::readRecoveredDescriptors)
                                .thenAccept(
                                        nodes -> {
                                            var node =
                                                    nodes.get(
                                                            preserved
                                                                    .allocation()
                                                                    .descriptor()
                                                                    .rid());
                                            if (node == null
                                                    || node.lifecycleGeneration()
                                                            != preserved
                                                                    .allocation()
                                                                    .descriptorLifecycleGeneration()
                                                    || !node.ownerId().equals(owner.ownerId())
                                                    || node.leaseGeneration()
                                                            != owner.leaseGeneration())
                                                throw new RecoveryRejectedException(
                                                        "Preserved descriptor changed");
                                        });
            }
            CompletionStage<Void> confirmation = descriptor;
            attempts.add(
                    submitted
                            .handle(
                                    (ignored, failure) -> {
                                        if (failure == null)
                                            return recoverRecord(
                                                    episode, record, owner, confirmation);
                                        return stateLane
                                                .runAsync(
                                                        () ->
                                                                staysPreservedCore(
                                                                        episode,
                                                                        record,
                                                                        owner,
                                                                        !unconfirmedRecovery(
                                                                                failure)))
                                                .thenCompose(
                                                        done ->
                                                                cleanupDiscardedExecution(
                                                                        record.execution, owner));
                                    })
                            .thenCompose(Function.identity())
                            .toCompletableFuture());
        }
        CompletableFuture.allOf(attempts.toArray(CompletableFuture[]::new))
                .handle(
                        (ignored, failure) ->
                                stateLane.runAsync(
                                        () -> {
                                            if (episode.recovery == completion)
                                                episode.recovery = null;
                                            finishRecoveryCore(episode);
                                            if (failure != null)
                                                throw new CompletionException(unwrap(failure));
                                            return null;
                                        }))
                .thenCompose(Function.identity())
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) completion.complete(null);
                            else completion.completeExceptionally(unwrap(failure));
                        });
    }

    private CompletionStage<Map<RoutingId, ZLinkMeshNodeDescriptor>> readRecoveredDescriptors(
            String mesh) {
        return withinDeadline(
                        () -> ZLinkStoreLocationResolvers.listMeshNodes(locationStore(), mesh),
                        saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos()))
                .thenApply(
                        nodes -> {
                            var byRid = new HashMap<RoutingId, ZLinkMeshNodeDescriptor>();
                            for (var node : nodes) byRid.put(node.rid(), node);
                            return byRid;
                        });
    }

    private CompletionStage<Void> recoverRecord(
            StoreOutage episode,
            Preservation record,
            ZLinkLocationOwnerToken owner,
            CompletionStage<Void> descriptor) {
        return stateLane
                .<Supplier<CompletionStage<Void>>>runAsync(
                        () -> {
                            if (record.execution.operation != null
                                    || record.execution.key == null && !owner.equals(episode.token))
                                return () -> CompletableFuture.completedFuture(null);
                            var completion = new CompletableFuture<Void>();
                            record.execution.operation = completion;
                            return () ->
                                    confirmRecovery(episode, record, owner, descriptor)
                                            .handle(
                                                    (snapshot, failure) ->
                                                            settleRecovery(
                                                                    episode,
                                                                    record,
                                                                    owner,
                                                                    snapshot,
                                                                    failure,
                                                                    completion))
                                            .thenCompose(Function.identity());
                        })
                .thenCompose(Supplier::get);
    }

    private CompletionStage<ZLinkAuthoritySnapshot> confirmRecovery(
            StoreOutage episode,
            Preservation record,
            ZLinkLocationOwnerToken owner,
            CompletionStage<Void> descriptor) {
        return CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                record.execution.discarded()
                                        ? CompletableFuture.<ZLinkAuthoritySnapshot>completedFuture(
                                                null)
                                        : recoverAuthority(episode, record, owner))
                .thenCompose(
                        snapshot ->
                                stateLane
                                        // Late Store success is evidence for cleanup, never
                                        // permission to reopen.
                                        .runAsync(
                                                () ->
                                                        staysPreservedCore(
                                                                episode, record, owner, false))
                                        .thenCompose(
                                                preserved ->
                                                        !preserved
                                                                ? CompletableFuture.completedFuture(
                                                                        snapshot)
                                                                : descriptor.thenApply(
                                                                        ignored -> snapshot)));
    }

    /**
     * §5.1: the one decision that follows a confirmation. An object that ended has already left the
     * outage and is not discarded. An attempt under a replaced token decides nothing; the next
     * heartbeat confirms again.
     */
    private boolean staysPreservedCore(
            StoreOutage episode, Preservation record, ZLinkLocationOwnerToken owner, boolean lost) {
        if (outage != episode
                || episode.records.get(record.execution) != record
                || !owner.equals(ownerToken)) return false;
        if (!lost && !cutoffReached(episode)) return true;
        record.execution.discardCore();
        return false;
    }

    private CompletionStage<Void> settleRecovery(
            StoreOutage episode,
            Preservation record,
            ZLinkLocationOwnerToken owner,
            ZLinkAuthoritySnapshot snapshot,
            Throwable failure,
            CompletableFuture<Void> completion) {
        return stateLane
                .runAsync(
                        () ->
                                settleRecoveryCore(
                                        episode, record, owner, snapshot, failure, completion))
                .thenCompose(Supplier::get)
                .whenComplete(
                        (ignored, error) -> {
                            if (error != null)
                                completeExecution(record.execution, completion, error);
                        });
    }

    private Supplier<CompletionStage<Void>> settleRecoveryCore(
            StoreOutage episode,
            Preservation record,
            ZLinkLocationOwnerToken owner,
            ZLinkAuthoritySnapshot snapshot,
            Throwable failure,
            CompletableFuture<Void> completion) {
        Execution execution = record.execution;
        String parentKey = execution.parent.get();
        Execution parent = parentKey == null ? null : executions.get(parentKey);
        // The Store gave no answer, or its relocation is undecided: the object stays unconfirmed in
        // this outage, whatever its own lifecycle does meanwhile.
        boolean unconfirmed = failure != null && unconfirmedRecovery(failure);
        // §5.1: the Store answered with another content than an unchanged Ready while the object
        // closes or moves. Its own lifecycle settles that; recovery neither discards nor confirms
        // it.
        boolean unchangedReady = failure == null && snapshot != null && snapshot.steadyReady();
        boolean ownLifecycle = !unconfirmed && !unchangedReady && !execution.settled();
        boolean lost =
                failure != null
                        ? !unconfirmed
                        : execution.key != null && snapshot == null
                                || parentKey != null && (parent == null || parent.discarded());
        Supplier<CompletionStage<Void>> work;
        if (ownLifecycle) work = () -> finishRecoveredRecord(episode, record, false, owner);
        else if (!staysPreservedCore(episode, record, owner, lost) || failure != null)
            work = () -> cleanupDiscardedExecution(execution, owner);
        else if (parent != null && parent.retainedIn(episode)) {
            // Parent confirmation must leave the renew heartbeat free to advance.
            ZLinkStateLane.publishOutsideLane(
                    episode.records.get(parent).resumed,
                    (ignored, ended) ->
                            settleRecovery(episode, record, owner, snapshot, null, completion));
            return () -> CompletableFuture.completedFuture(null);
        } else work = () -> finishRecoveredRecord(episode, record, true, owner);
        return () ->
                work.get()
                        .whenComplete(
                                (done, terminal) ->
                                        completeExecution(execution, completion, terminal));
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

    private CompletionStage<Void> finishRecoveredRecord(
            StoreOutage episode,
            Preservation record,
            boolean confirmed,
            ZLinkLocationOwnerToken owner) {
        Execution execution = record.execution;
        return stateLane
                .<Supplier<CompletionStage<Void>>>runAsync(
                        () -> {
                            // The host may have written again after the confirmation read.
                            ZLinkAuthoritySnapshot current = execution.confirmed;
                            return !confirmed
                                            || current == null
                                            || !staysPreservedCore(episode, record, owner, false)
                                    ? () -> CompletableFuture.completedFuture(null)
                                    : () -> execution.apply.apply(current);
                        })
                .thenCompose(Supplier::get)
                .thenCompose(
                        ignored ->
                                stateLane.<Runnable>runAsync(
                                        () -> {
                                            if (!staysPreservedCore(episode, record, owner, false))
                                                return () -> {};
                                            episode.records.remove(execution, record);
                                            if (confirmed) episode.resolved.add(execution);
                                            if (!executionOpen && ownerAdmissionRevoked) {
                                                setExecutionOpenCore(
                                                        ownerLeaseWithinDeadlineCore());
                                                if (executionOpen
                                                        && ownerAdmissionDeadlineNanos
                                                                < episode.cutoffNanos)
                                                    scheduleOwnerDeadlinesCore();
                                            }
                                            record.resumed.complete(null);
                                            finishRecoveryCore(episode);
                                            return execution::resumeCore;
                                        }))
                .thenAccept(Runnable::run)
                .thenCompose(ignored -> cleanupDiscardedExecution(execution, owner));
    }

    /** Ends the outage once a lease succeeded after it and no object is left to confirm. */
    private void finishRecoveryCore(StoreOutage episode) {
        if (outage != episode
                || episode.discarded
                || !episode.leaseReturned
                || !episode.records.isEmpty()) return;
        outage = null;
        setExecutionOpenCore(ownerLeaseWithinDeadlineCore());
        scheduleOwnerDeadlinesCore();
    }

    private CompletionStage<ZLinkAuthoritySnapshot> recoverAuthority(
            StoreOutage episode, Preservation record, ZLinkLocationOwnerToken owner) {
        if (record.execution.key == null) return CompletableFuture.completedFuture(null);
        long deadline = saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos());
        return CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                owner.equals(episode.token)
                                        ? confirmRetained(
                                                record.execution,
                                                owner,
                                                null,
                                                record.execution.confirmed,
                                                deadline)
                                        : preserveRetained(episode, record, owner, deadline))
                .exceptionallyCompose(
                        failure -> {
                            Throwable error = unwrap(failure);
                            return CompletableFuture.failedFuture(
                                    error instanceof RecoveryRejectedException
                                            ? error
                                            : new RecoveryUnconfirmedException(error));
                        });
    }

    /**
     * Confirms, under the same token, that the Store still holds the content this host recorded.
     * The Store can apply an own write before its result is recorded. A difference is therefore
     * final only when reading the Store and then the record once more shows neither changed.
     */
    private CompletionStage<ZLinkAuthoritySnapshot> confirmRetained(
            Execution execution,
            ZLinkLocationOwnerToken owner,
            ZLinkAuthorityReadResult previous,
            ZLinkAuthoritySnapshot before,
            long deadline) {
        return withinDeadline(() -> locationStore().read(execution.key, () -> false), deadline)
                .thenCompose(
                        read ->
                                stateLane.runAsync(
                                        () ->
                                                compareRetainedCore(
                                                        execution, owner, previous, before, read,
                                                        deadline)))
                .thenCompose(Supplier::get);
    }

    private Supplier<CompletionStage<ZLinkAuthoritySnapshot>> compareRetainedCore(
            Execution execution,
            ZLinkLocationOwnerToken owner,
            ZLinkAuthorityReadResult previous,
            ZLinkAuthoritySnapshot before,
            ZLinkAuthorityReadResult read,
            long deadline) {
        // The relocation flow settles a running relocation; recovery neither opens nor discards it.
        if (read instanceof ZLinkAuthoritySnapshot stored
                && stored.relocationUndecided(execution.relocating))
            throw new RecoveryUnconfirmedException(
                    new IllegalStateException("Relocation is undecided"));
        ZLinkAuthoritySnapshot recorded = execution.confirmed;
        if (recorded != null
                && read instanceof ZLinkAuthoritySnapshot current
                && current.ownerLeaseGeneration() == owner.leaseGeneration()
                && recorded.sameContent(current)) {
            // A write recorded while the Store was being read is at least as new as the read.
            if (recorded == before) execution.confirmed = current;
            return () -> CompletableFuture.completedFuture(current);
        }
        if (recorded == before && sameStoreVersion(previous, read))
            throw new RecoveryRejectedException("Preserved authority changed");
        return () -> confirmRetained(execution, owner, read, recorded, deadline);
    }

    private static boolean sameStoreVersion(
            ZLinkAuthorityReadResult previous, ZLinkAuthorityReadResult read) {
        if (previous instanceof ZLinkAuthoritySnapshot before)
            return read instanceof ZLinkAuthoritySnapshot current
                    && before.storeVersion().equals(current.storeVersion());
        return previous != null && !(read instanceof ZLinkAuthoritySnapshot);
    }

    /** Replaces an expired token on the exact authority version that this host recorded. */
    private CompletionStage<ZLinkAuthoritySnapshot> preserveRetained(
            StoreOutage episode,
            Preservation record,
            ZLinkLocationOwnerToken owner,
            long deadline) {
        return withinDeadline(
                        () -> locationStore().read(record.execution.key, () -> false), deadline)
                .thenCompose(
                        read -> {
                            ZLinkAuthoritySnapshot preserved = record.execution.confirmed;
                            if (preserved == null
                                    || !(read instanceof ZLinkAuthoritySnapshot current)
                                    || !preserved.sameIncarnation(current)
                                    || !preserved.allocation().equals(current.allocation())
                                    || !current.steadyReady())
                                return CompletableFuture.failedFuture(
                                        new RecoveryRejectedException(
                                                "Preserved authority changed"));
                            ZLinkAuthorityPut put = ZLinkAuthorityPut.preserve(preserved, owner);
                            // §10: exact intended bytes confirm a previous indeterminate Preserve.
                            if (matchesRecovery(preserved, current, owner, put))
                                return CompletableFuture.completedFuture(current);
                            long started = monotonicNow.getAsLong();
                            if (record.execution.discarded()
                                    || record.resumed.isCompletedExceptionally()
                                    || episode.discarded)
                                return CompletableFuture.failedFuture(
                                        new RecoveryRejectedException(
                                                "Preserved incarnation discarded"));
                            if (saturatingAdd(started, ownerLeaseRenewTimeout.toNanos())
                                            - episode.cutoffNanos
                                    > 0L)
                                return CompletableFuture.failedFuture(
                                        new RecoveryUnconfirmedException(
                                                new TimeoutException(
                                                        "Preserve cannot be submitted before the original cutoff")));
                            if (!put.matchesPreserved(current))
                                return CompletableFuture.failedFuture(
                                        new RecoveryRejectedException(
                                                "Preserve lost its expected version"));
                            long writeDeadline =
                                    saturatingAdd(started, ownerLeaseRenewTimeout.toNanos());
                            return withinDeadline(
                                            () ->
                                                    locationStore()
                                                            .compareExchange(
                                                                    record.execution.key,
                                                                    new ZLinkAuthorityExpectFound(
                                                                            preserved
                                                                                    .storeVersion()),
                                                                    put,
                                                                    () -> false),
                                            writeDeadline)
                                    .handle(
                                            (result, failure) -> {
                                                if (failure == null)
                                                    return result
                                                                    instanceof
                                                                    ZLinkAuthorityStored stored
                                                            ? CompletableFuture.completedFuture(
                                                                    stored.snapshot(
                                                                            record.execution.key))
                                                            : CompletableFuture
                                                                    .<ZLinkAuthoritySnapshot>
                                                                            failedFuture(
                                                                                    new RecoveryRejectedException(
                                                                                            "Preserve conflicted"));
                                                return withinDeadline(
                                                                () ->
                                                                        locationStore()
                                                                                .read(
                                                                                        record.execution
                                                                                                .key,
                                                                                        () ->
                                                                                                false),
                                                                saturatingAdd(
                                                                        monotonicNow.getAsLong(),
                                                                        ownerLeaseRenewTimeout
                                                                                .toNanos()))
                                                        .thenCompose(
                                                                exact -> {
                                                                    if (exact
                                                                            instanceof
                                                                            ZLinkAuthoritySnapshot
                                                                                    found) {
                                                                        if (matchesRecovery(
                                                                                preserved, found,
                                                                                owner, put))
                                                                            return CompletableFuture
                                                                                    .completedFuture(
                                                                                            found);
                                                                        if (put.matchesPreserved(
                                                                                found))
                                                                            return CompletableFuture
                                                                                    .failedFuture(
                                                                                            new RecoveryUnconfirmedException(
                                                                                                    unwrap(
                                                                                                            failure)));
                                                                    }
                                                                    return CompletableFuture
                                                                            .failedFuture(
                                                                                    new RecoveryRejectedException(
                                                                                            "Preserve confirmation differs"));
                                                                });
                                            })
                                    .thenCompose(Function.identity());
                        })
                .thenCompose(
                        written ->
                                recordAuthorityWrite(record.execution.key, () -> written)
                                        .thenApply(ignored -> written));
    }

    private static boolean matchesRecovery(
            ZLinkAuthoritySnapshot preserved,
            ZLinkAuthoritySnapshot current,
            ZLinkLocationOwnerToken owner,
            ZLinkAuthorityPut put) {
        return preserved.sameIncarnation(current)
                && preserved.allocation().equals(current.allocation())
                && current.ownerLeaseGeneration() == owner.leaseGeneration()
                && java.util.Arrays.equals(current.payload(), put.payload());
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
                            var completion = new CompletableFuture<Void>();
                            execution.operation = completion;
                            return () ->
                                    CompletableFuture.completedFuture(null)
                                            .thenCompose(
                                                    ignored ->
                                                            cleanupDiscardedExecution(
                                                                    execution, owner))
                                            .whenComplete(
                                                    (ignored, failure) ->
                                                            completeExecution(
                                                                    execution,
                                                                    completion,
                                                                    failure));
                        })
                .thenCompose(Supplier::get);
    }

    private CompletionStage<Void> cleanupDiscardedExecution(
            Execution execution, ZLinkLocationOwnerToken owner) {
        if (!execution.discarded()) return CompletableFuture.completedFuture(null);
        CompletionStage<Boolean> cleanup =
                execution
                        .localCompletion
                        .get()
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
                                                                                                child ->
                                                                                                        executions
                                                                                                                .containsValue(
                                                                                                                        child)))))
                        .thenCompose(
                                membersDone ->
                                        !membersDone
                                                ? CompletableFuture.completedFuture(false)
                                                : execution.confirmed == null
                                                        ? CompletableFuture.completedFuture(true)
                                                        : locationStore()
                                                                .cleanupDiscarded(
                                                                        execution.key,
                                                                        execution.confirmed,
                                                                        owner,
                                                                        () -> false));
        return cleanup.thenCompose(
                done ->
                        stateLane.runAsync(
                                () -> {
                                    if (done) {
                                        executions.remove(execution, execution);
                                        executions.remove(
                                                execution.key == null ? execution : execution.key,
                                                execution);
                                    }
                                    return null;
                                }));
    }

    private static boolean unconfirmedRecovery(Throwable failure) {
        Throwable error = unwrap(failure);
        if (error instanceof ZLinkLocationStoreFailure) return true;
        if (error instanceof ZLinkFrameworkException frameworkFailure)
            return frameworkFailure.kind() == ZLinkFrameworkErrorKind.UNAVAILABLE;
        return error instanceof TimeoutException
                || error instanceof CancellationException
                || error instanceof RecoveryUnconfirmedException;
    }

    private static final class RecoveryUnconfirmedException extends RuntimeException {
        RecoveryUnconfirmedException(Throwable cause) {
            super(cause);
        }
    }

    private static final class RecoveryRejectedException extends IllegalStateException {
        RecoveryRejectedException(String message) {
            super(message);
        }
    }

    /** Records renewal failures only for the lifecycle that requested them. */
    private <T> CompletionStage<T> reportRenewalFailure(
            CompletionStage<T> renewal, CompletableFuture<Void> lifecycle, T failedResult) {
        return renewal.exceptionallyCompose(
                failure ->
                        stateLane.runAsync(
                                () -> {
                                    if (started && ownsStartupCore(lifecycle)) {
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

    private CompletionStage<Void> claimOwnerLease(CompletableFuture<Void> lifecycle) {
        long deadlineNanos =
                saturatingAdd(monotonicNow.getAsLong(), ownerLeaseRenewTimeout.toNanos());
        return claimOwnerLease(lifecycle, deadlineNanos);
    }

    private CompletionStage<Void> claimOwnerLease(
            CompletableFuture<Void> lifecycle, long deadlineNanos) {
        StoreOutage episode = outage;
        ZLinkLocationOwnerToken previousToken = ownerToken;
        long operationStartedNanos = monotonicNow.getAsLong();
        if (deadlineNanos - operationStartedNanos <= 0L)
            return CompletableFuture.failedFuture(
                    new TimeoutException("owner lease operation timed out"));
        return resolveOwnerLeaseClaim(
                        deadlineNanos,
                        stores.ownerLeaseStore()
                                .claimOwnerLease(ownerId, ownerLeaseTtl, this::discardIsolated),
                        episode,
                        previousToken,
                        () -> false)
                .handle(
                        (claimed, failure) ->
                                installOwnerLease(
                                        claimed, failure, operationStartedNanos, lifecycle))
                .thenCompose(stage -> stage);
    }

    private CompletionStage<ZLinkOwnerLeaseClaimed> resolveOwnerLeaseClaim(
            long deadlineNanos,
            CompletionStage<ZLinkOwnerLeaseClaimResult> claimOperation,
            StoreOutage episode,
            ZLinkLocationOwnerToken previousToken,
            BooleanSupplier cancelled) {
        Supplier<CompletionStage<ZLinkOwnerLeaseReadResult>> confirm =
                () ->
                        withinDeadline(
                                () ->
                                        cancelled.getAsBoolean()
                                                ? CompletableFuture.failedFuture(
                                                        new CancellationException())
                                                : stores.ownerLeaseStore()
                                                        .confirmOwnerLease(
                                                                ownerId, this::discardIsolated),
                                deadlineNanos);
        return withinDeadline(claimOperation, deadlineNanos)
                .<CompletionStage<ZLinkOwnerLeaseClaimResult>>handle(
                        (result, failure) -> {
                            if (failure == null) {
                                return CompletableFuture.completedFuture(result);
                            }
                            return confirmClaimAfterFailure(failure, confirm);
                        })
                .thenCompose(result -> result)
                .thenCompose(
                        result ->
                                result
                                                instanceof
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkOwnerLeaseClaimConflict
                                        ? confirmClaimAfterConflict(
                                                result, confirm, episode, previousToken)
                                        : CompletableFuture.completedFuture(result))
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkOwnerLeaseClaimed claimed) {
                                return CompletableFuture.completedFuture(claimed);
                            }
                            return CompletableFuture.failedFuture(
                                    new OwnerLeaseClaimRejectedException(
                                            result instanceof ZLinkOwnerLeaseGenerationExhausted
                                                    ? "owner lease generation is exhausted"
                                                    : "owner lease is already claimed"));
                        });
    }

    private CompletionStage<Void> installOwnerLease(
            ZLinkOwnerLeaseClaimed claimed,
            Throwable failure,
            long operationStartedNanos,
            CompletableFuture<Void> lifecycle) {
        return stateLane.runAsync(
                () -> {
                    if (!started || !ownsStartupCore(lifecycle)) {
                        throw new CancellationException("owner lease lifecycle ended");
                    }
                    ownerLeaseOperationStartedNanos = operationStartedNanos;
                    if (failure != null) throw new CompletionException(unwrap(failure));
                    installOwnerLeaseCore(claimed, operationStartedNanos);
                    return null;
                });
    }

    private void installOwnerLeaseCore(ZLinkOwnerLeaseClaimed claimed, long operationStartedNanos) {
        recoveryPreviousOwnerToken = ownerToken;
        ownerToken = claimed.token();
        if (recoveryPreviousOwnerToken != null && !recoveryPreviousOwnerToken.equals(ownerToken))
            ownerLeaseEndedListener.accept(recoveryPreviousOwnerToken);
        ownerAdmissionRevoked =
                recoveryPreviousOwnerToken != null && ownerLeaseRecoveryListener != null;
        recordSuccessfulLeaseCore(
                claimed.leaseExpiresAt(), claimed.storeNow(), operationStartedNanos, false);
        observeSuccessfulLeaseCore(operationStartedNanos, false, null);
    }

    private CompletionStage<ZLinkOwnerLeaseClaimResult> confirmClaimAfterConflict(
            ZLinkOwnerLeaseClaimResult conflict,
            Supplier<CompletionStage<ZLinkOwnerLeaseReadResult>> confirm,
            StoreOutage episode,
            ZLinkLocationOwnerToken previousToken) {
        return observeLeaseOperation(confirm)
                .thenCompose(
                        exact ->
                                stateLane.runAsync(
                                        () -> {
                                            if (episode != null
                                                    && outage == episode
                                                    && previousToken.equals(ownerToken)
                                                    && discardChangedOwnerLeaseCore(
                                                            episode, previousToken, exact))
                                                throw new OwnerLeaseClaimRejectedException(
                                                        "owner lease changed during recovery");
                                            return exact;
                                        }))
                .handle(
                        (result, failure) ->
                                failure == null
                                                && result instanceof ZLinkOwnerLeaseFound found
                                                && ownerId.equals(found.token().ownerId())
                                        ? new ZLinkOwnerLeaseClaimed(
                                                found.token(),
                                                found.leaseExpiresAt(),
                                                found.storeNow())
                                        : conflict);
    }

    private CompletionStage<ZLinkOwnerLeaseClaimResult> confirmClaimAfterFailure(
            Throwable failure, Supplier<CompletionStage<ZLinkOwnerLeaseReadResult>> confirm) {
        return observeLeaseOperation(confirm)
                .thenCompose(
                        result ->
                                result instanceof ZLinkOwnerLeaseFound found
                                                && ownerId.equals(found.token().ownerId())
                                        ? CompletableFuture.completedFuture(
                                                new ZLinkOwnerLeaseClaimed(
                                                        found.token(),
                                                        found.leaseExpiresAt(),
                                                        found.storeNow()))
                                        : CompletableFuture.failedFuture(failure));
    }

    /**
     * Bounds the complete descriptor repository operation, including confirmation reads, by the
     * existing renew timeout. The Store stage and its input remain alive after the caller's
     * deadline; only this wait completes, so late Store results can finish normally.
     */
    private record DescriptorPublication(
            CompletableFuture<Void> submitted, CompletableFuture<Void> confirmed) {}

    public <T> CompletionStage<T> writeDescriptor(
            ZLinkMeshNodeDescriptorKey key, Supplier<CompletionStage<T>> write) {
        StoreOutage episode = outage;
        if (episode == null) return writeDescriptor(write);
        var publication =
                new DescriptorPublication(new CompletableFuture<>(), new CompletableFuture<>());
        episode.descriptors.put(key, publication);
        var operation =
                writeDescriptor(
                        () -> {
                            try {
                                var request = write.get();
                                publication.submitted().complete(null);
                                return request;
                            } catch (RuntimeException failure) {
                                publication.submitted().completeExceptionally(failure);
                                throw failure;
                            }
                        });
        operation.whenComplete(
                (result, failure) -> {
                    if (failure != null) {
                        publication.submitted().completeExceptionally(unwrap(failure));
                        publication.confirmed().completeExceptionally(unwrap(failure));
                    } else publication.confirmed().complete(null);
                });
        return operation;
    }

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
        ScheduledFuture<?> timeout =
                heartbeatExecutor.schedule(
                        () -> completion.completeExceptionally(new OwnerLeaseDeadlineExceeded()),
                        remainingNanos,
                        TimeUnit.NANOSECONDS);
        completion.whenComplete((result, failure) -> timeout.cancel(false));
        return completion;
    }

    private <T> CompletionStage<T> withinDeadline(
            Supplier<CompletionStage<T>> operation, long deadlineNanos) {
        if (deadlineNanos - monotonicNow.getAsLong() <= 0L) {
            return CompletableFuture.failedFuture(new OwnerLeaseDeadlineExceeded());
        }
        return withinDeadline(operation.get(), deadlineNanos);
    }

    /**
     * Runs the same owner-scoped work at startup and after renewal, with one in-flight operation.
     */
    public CompletionStage<Void> publishWithStartupOwnerLease() {
        return republishAfterOwnerLeaseRecovery(this::startupCompletion, false, () -> {});
    }

    /** Objects outside the outage, such as an Entry Spot, held work until this token admits. */
    private void resumeHeldWorkCore() {
        var held = List.copyOf(executions.values());
        ownerAdmissionNotificationLane.runAsync(
                () -> {
                    held.forEach(Execution::resumeCore);
                    return null;
                });
    }

    private CompletionStage<Void> republishAfterOwnerLeaseRecovery(
            Supplier<CompletableFuture<Void>> lifecycleSource, boolean admissionWasOpen) {
        return republishAfterOwnerLeaseRecovery(lifecycleSource, admissionWasOpen, () -> {});
    }

    private CompletionStage<Void> republishAfterOwnerLeaseRecovery(
            Supplier<CompletableFuture<Void>> lifecycleSource,
            boolean admissionWasOpen,
            Runnable submitted) {
        var drained = new CompletableFuture<Void>();
        var publicationWait =
                stateLane
                        .<Supplier<CompletionStage<Void>>>runAsync(
                                () -> {
                                    var lifecycle = lifecycleSource.get();
                                    if (!started
                                            || !ownsStartupCore(lifecycle)
                                            || ownerLeaseRecoveryListener == null) {
                                        return () -> {
                                            submitted.run();
                                            return CompletableFuture.completedFuture(null);
                                        };
                                    }
                                    if (ownerLeaseRecoveryOperation != null
                                            && !ownerLeaseRecoveryOperation.completion().isDone()) {
                                        var running = ownerLeaseRecoveryOperation.completion();
                                        return () -> {
                                            running.whenComplete(
                                                    (ignored, failure) -> submitted.run());
                                            return running;
                                        };
                                    }
                                    var completion = new CompletableFuture<Void>();
                                    var previousDrain =
                                            ownerLeaseRecoveryOperation == null
                                                    ? CompletableFuture.<Void>completedFuture(null)
                                                    : ownerLeaseRecoveryOperation.drained();
                                    var operation =
                                            new RecoveryPublication(
                                                    completion, new CompletableFuture<>());
                                    ownerLeaseRecoveryOperation = operation;
                                    var listener = ownerLeaseRecoveryListener;
                                    StoreOutage recoveryEpisode = outage;
                                    var publishingOwner = ownerToken;
                                    return () -> {
                                        CompletableFuture.allOf(previousDrain, drained)
                                                .thenCompose(
                                                        ignored ->
                                                                stateLane.runAsync(
                                                                        () -> {
                                                                            if (ownerLeaseRecoveryOperation
                                                                                    == operation)
                                                                                ownerLeaseRecoveryOperation =
                                                                                        null;
                                                                        }))
                                                .whenComplete(
                                                        (ignored, failure) -> {
                                                            if (failure == null)
                                                                operation.drained().complete(null);
                                                            else
                                                                operation
                                                                        .drained()
                                                                        .completeExceptionally(
                                                                                unwrap(failure));
                                                        });
                                        if (completion.isDone()) return completion;
                                        var publication =
                                                CompletableFuture.<Void>completedFuture(null)
                                                        .thenCompose(
                                                                ignored -> {
                                                                    try {
                                                                        return listener.apply(
                                                                                admissionWasOpen);
                                                                    } finally {
                                                                        submitted.run();
                                                                    }
                                                                });
                                        completion.whenComplete(
                                                (ignored, failure) -> {
                                                    if (completion.isCancelled())
                                                        publication.cancel(false);
                                                });
                                        return publication
                                                .handle(
                                                        (ignored, failure) ->
                                                                stateLane.runAsync(
                                                                        () -> {
                                                                            if (started
                                                                                    && ownsStartupCore(
                                                                                            lifecycle)
                                                                                    && Objects
                                                                                            .equals(
                                                                                                    publishingOwner,
                                                                                                    ownerToken)) {
                                                                                if (failure
                                                                                        == null) {
                                                                                    if (ownerAdmissionRevoked) {
                                                                                        ownerAdmissionRevoked =
                                                                                                false;
                                                                                        resumeHeldWorkCore();
                                                                                        if (outage
                                                                                                        == null
                                                                                                || outage.discarded) {
                                                                                            setExecutionOpenCore(
                                                                                                    isOwnerAdmissionOpenCore());
                                                                                            scheduleOwnerDeadlinesCore();
                                                                                        } else {
                                                                                            publishOwnerAdmissionStateCore();
                                                                                        }
                                                                                    }
                                                                                } else if (recoveryEpisode
                                                                                        == null) {
                                                                                    ownerAdmissionRevoked =
                                                                                            true;
                                                                                    setExecutionOpenCore(
                                                                                            false);
                                                                                } else {
                                                                                    setExecutionOpenCore(
                                                                                            executionOpen
                                                                                                    && ownerLeaseWithinDeadlineCore());
                                                                                    scheduleOwnerDeadlinesCore();
                                                                                }
                                                                            }
                                                                            return failure;
                                                                        }))
                                                .thenCompose(stage -> stage)
                                                .handle(
                                                        (failure, laneFailure) -> {
                                                            Throwable terminalFailure =
                                                                    laneFailure == null
                                                                            ? failure
                                                                            : laneFailure;
                                                            if (terminalFailure == null)
                                                                completion.complete(null);
                                                            else {
                                                                Throwable cause =
                                                                        unwrap(terminalFailure);
                                                                if (!(cause
                                                                        instanceof
                                                                        UnconfirmedPublicationException)) {
                                                                    Supplier<Long> cleanup =
                                                                            inStateLane(
                                                                                    () ->
                                                                                            started
                                                                                                            && ownsStartupCore(
                                                                                                                    lifecycle)
                                                                                                    ? startupLifecycle
                                                                                                            .hostStopDeadline()
                                                                                                    : null);
                                                                    if (cleanup != null)
                                                                        cleanup.get();
                                                                }
                                                                completion.completeExceptionally(
                                                                        cause);
                                                            }
                                                            return null;
                                                        })
                                                .thenCompose(ignored -> completion);
                                    };
                                })
                        .thenCompose(Supplier::get);
        // Each replacement retains preceding listener and cancellation drains.
        // Completion permits a fresh publication; drain remains the shutdown barrier.
        publicationWait.whenComplete((ignored, failure) -> drained.complete(null));
        return publicationWait;
    }

    private void attemptInitialOwnerLeaseClaim(
            StartupLifecycle lifecycle, ZLinkTelemetryOwner.Host telemetryHost) {
        CompletableFuture<Void> completion = lifecycle.completion();
        boolean shouldClaim =
                inStateLane(() -> started && ownsStartupCore(completion) && !completion.isDone());
        if (!shouldClaim) {
            lifecycle.cleanup().complete(null);
            return;
        }
        long operationStartedNanos = monotonicNow.getAsLong();
        long deadlineNanos = saturatingAdd(operationStartedNanos, ownerLeaseRenewTimeout.toNanos());
        CompletionStage<ZLinkOwnerLeaseClaimResult> claimOperation =
                stores.ownerLeaseStore()
                        .claimOwnerLease(ownerId, ownerLeaseTtl, this::discardIsolated);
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
                                                    "location.startup_claim_cleanup_abandoned owner="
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
        resolveOwnerLeaseClaim(deadlineNanos, claimOperation, null, null, completion::isCancelled)
                .handle(
                        (claimed, failure) ->
                                stateLane
                                        .runAsync(
                                                () ->
                                                        installStartupClaimCore(
                                                                completion,
                                                                claimed,
                                                                failure,
                                                                operationStartedNanos))
                                        .thenCompose(Supplier::get));
    }

    /**
     * Applies the startup claim result to lane state and selects its completion outside the lane.
     */
    private Supplier<CompletionStage<Void>> installStartupClaimCore(
            CompletableFuture<Void> completion,
            ZLinkOwnerLeaseClaimed claimed,
            Throwable failure,
            long operationStartedNanos) {
        boolean ownsStartup = ownsStartupCore(completion);
        if (!ownsStartup || !started || completion.isCancelled()) {
            if (ownsStartup) {
                ownerToken = null;
                ownerAdmissionRevoked = true;
                setExecutionOpenCore(false);
            }
            return () -> CompletableFuture.completedFuture(null);
        }
        ownerLeaseOperationStartedNanos = operationStartedNanos;
        if (failure == null) {
            installOwnerLeaseCore(claimed, operationStartedNanos);
        } else {
            recordFailureCore(failureMessage(failure));
            Throwable cause = unwrap(failure);
            if (cause instanceof OwnerLeaseClaimRejectedException
                    || cause instanceof ZLinkConfigurationException
                    || cause instanceof ZLinkFrameworkException error
                            && error.kind() == ZLinkFrameworkErrorKind.DATA_LOST) {
                started = false;
                return () -> {
                    completion.completeExceptionally(cause);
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
     * Schedules the heartbeat once per start. Scheduling does not wait, so it stays in the turn.
     */
    private void startHeartbeatCore() {
        if (!started || (heartbeatTask != null && !heartbeatTask.isDone())) {
            return;
        }
        long scheduledAt = ownerLeaseOperationStartedNanos + heartbeatInterval.toNanos();
        long delay = Math.max(0L, scheduledAt - monotonicNow.getAsLong());
        CompletableFuture<Void> lifecycle = startupCompletion();
        heartbeatTask =
                heartbeatExecutor.schedule(
                        () -> renewOwnerLeaseOnHeartbeat(lifecycle, scheduledAt),
                        delay,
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
                            cancelOutageCore();
                            ownerToken = null;
                            ownerAdmissionRevoked = true;
                            setExecutionOpenCore(false);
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
        return withinDeadline(() -> stores.ownerLeaseStore().readOwnerLease(ownerId), deadlineNanos)
                .thenCompose(
                        result ->
                                stateLane.runAsync(
                                        () -> {
                                            if (result instanceof ZLinkOwnerLeaseFound found
                                                    && ownerId.equals(found.token().ownerId())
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
        StopState state =
                inStateLane(
                        () -> {
                            started = false;
                            cancelOutageCore();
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
    }

    private void renewOwnerLeaseOnHeartbeat(CompletableFuture<Void> lifecycle, long scheduledAt) {
        long firedNanos = monotonicNow.getAsLong();
        stateLane
                .<Supplier<CompletionStage<Supplier<CompletionStage<Boolean>>>>>runAsync(
                        () -> {
                            if (!started || !ownsStartupCore(lifecycle)) {
                                return () ->
                                        CompletableFuture.completedFuture(
                                                () -> CompletableFuture.completedFuture(false));
                            }
                            heartbeatTask = null;
                            var renewal = ownerLeaseRenewalCore(lifecycle);
                            return () -> {
                                recordLeaseLateness(
                                        Duration.ofNanos(Math.max(0L, firedNanos - scheduledAt)));
                                return renewal.get();
                            };
                        })
                .thenCompose(Supplier::get)
                .whenComplete(
                        (ignored, failure) ->
                                stateLane.runAsync(
                                        () -> {
                                            if (ownsStartupCore(lifecycle)) {
                                                startHeartbeatCore();
                                            }
                                            return null;
                                        }))
                .thenCompose(Supplier::get);
    }

    private void recordSuccessfulLeaseCore(
            Instant leaseExpiresAt, Instant storeNow, long operationStartedNanos, boolean renewal) {
        Duration admissionLifetime =
                Duration.between(storeNow, leaseExpiresAt).minus(ownerLeaseFencingMargin);
        if (admissionLifetime.isZero() || admissionLifetime.isNegative()) {
            throw new IllegalStateException(
                    "The owner lease does not leave a positive admission lifetime.");
        }
        // This lease replaces both deadlines, so record first what the old ones already ended.
        StoreOutage episode = outage;
        if (episode != null && !episode.discarded) {
            if (cutoffReached(episode)) discardOutageCore(episode);
            else if (!isOwnerAdmissionOpenCore())
                episode.expiredLeaseNanos = lastSuccessfulLeaseRequestStartedNanos;
        }
        Long previousLeaseNanos = lastSuccessfulLeaseRequestStartedNanos;
        if (lastSuccessfulLeaseRequestStartedNanos == null
                || operationStartedNanos - lastSuccessfulLeaseRequestStartedNanos >= 0L) {
            lastSuccessfulLeaseRequestStartedNanos = operationStartedNanos;
        }
        ownerAdmissionDeadlineNanos =
                saturatingAdd(operationStartedNanos, admissionLifetime.toNanos());
        // §5.1: only a renewal of the token of this outage extends T; a new claim does not.
        if (renewal
                && episode != null
                && !episode.discarded
                && Objects.equals(episode.token, ownerToken)) {
            episode.cutoffNanos = retentionCutoffCore();
            confirmSettledCore(episode, previousLeaseNanos);
        }
        if (ownerLeaseRecoveryListener == null) ownerAdmissionRevoked = false;
        publishOwnerAdmissionStateCore();
        ownerLeaseRenewedAt = storeNow;
        lastError = null;
    }

    private CompletionStage<Void> recordFailure(String message) {
        return stateLane.runAsync(
                () -> {
                    recordFailureCore(message);
                    return null;
                });
    }

    private void recordFailureCore(String message) {
        setExecutionOpenCore(false);
        lastError = message == null || message.isBlank() ? "owner lease operation failed" : message;
    }

    private static void cancel(Future<?> task) {
        if (task != null) {
            task.cancel(false);
        }
    }

    private record StartState(StartupLifecycle lifecycle, boolean claim) {}

    private record StopState(
            boolean shouldStop,
            ScheduledFuture<?> heartbeat,
            ZLinkLocationOwnerToken token,
            StartupLifecycle lifecycle,
            CompletableFuture<Void> completion,
            RecoveryPublication recovery,
            CompletableFuture<Void> isolationCleanup) {}

    record RecoveryPublication(
            CompletableFuture<Void> completion, CompletableFuture<Void> drained) {}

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

    private record RenewState(
            RoutingId nodeRid, ZLinkLocationOwnerToken token, StoreOutage outage) {}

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

    private static Duration requireNonNegative(Duration value, String name) {
        if (value == null || value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative.");
        }
        return value;
    }

    private boolean isOwnerAdmissionOpenCore() {
        return !ownerAdmissionRevoked && ownerLeaseWithinDeadlineCore();
    }

    private boolean ownerLeaseWithinDeadlineCore() {
        return ownerToken != null
                && ownerAdmissionDeadlineNanos != 0L
                && monotonicNow.getAsLong() - ownerAdmissionDeadlineNanos < 0L;
    }

    private Optional<ZLinkLocationOwnerToken> admittedOwnerTokenCore() {
        return isOwnerAdmissionOpenCore() ? Optional.of(ownerToken) : Optional.empty();
    }

    private void ensureOwnerAdmissionOpenCore() {
        if (!isOwnerAdmissionOpenCore()) {
            throw ownerLeaseAdmissionClosed();
        }
    }

    /** Identifies failures caused by closed owner lease admission. */
    public static boolean isExecutionPaused(Throwable failure) {
        return unwrap(failure) instanceof OwnerLeaseAdmissionClosedException;
    }

    private OwnerLeaseAdmissionClosedException ownerLeaseAdmissionClosed() {
        long deadline = ownerAdmissionDeadlineNanos;
        String message;
        if (!started) {
            message = "The location runtime is stopping or stopped.";
        } else if (deadline == 0L) {
            message = "The owner lease admission is not open yet.";
        } else if (monotonicNow.getAsLong() - deadline >= 0L) {
            message = "The owner lease admission deadline has expired.";
        } else {
            message = "The owner lease admission is closed.";
        }
        return new OwnerLeaseAdmissionClosedException(message);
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

    private static Duration defaultOwnerLeaseRenewTimeout() {
        return new ZLinkLocationOptions().ownerLeaseRenewTimeout();
    }

    private static Duration defaultOwnerLeaseFencingMargin() {
        return new ZLinkLocationOptions().ownerLeaseFencingMargin();
    }
}
