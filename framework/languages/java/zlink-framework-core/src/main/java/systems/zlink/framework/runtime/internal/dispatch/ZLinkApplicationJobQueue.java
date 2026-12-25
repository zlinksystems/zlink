package systems.zlink.framework.runtime.internal.dispatch;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.metrics.ZLinkApplicationJobQueuePressureMetrics;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The single host-owned aggregate that admits ordinary inbound application jobs.
 *
 * <p>Every admission decision, pressure transition, job-memory charge, unpausable source count, and
 * global FIFO wait ordering lives here:
 *
 * <ul>
 *   <li><b>Pressure count</b> is the number of queued application jobs waiting for their handler to
 *       start. Pre-reserved supply permits and waiters are excluded.
 *   <li><b>Job memory</b> is {@code 4 KiB + payloadBytes * 2} per queued job, added when entering
 *       the owner queue and subtracted once when the permit is returned. Its limit is 5% of the
 *       minimum known positive Core memory limit and JVM max heap, floored, clamped to {@code [1,
 *       512 MiB]}, defaulting to {@code 512 MiB} when neither is known. A ClientServer reply that
 *       waits for send space adds the same charge while it waits. It is not a job, so it does not
 *       count in the pressure count.
 *   <li><b>Pausable sources</b> (RouteMesh ROUTER-ROUTER, ClientServer Server ROUTER, same-host
 *       created jobs) wait only while {@code jobMemory >= jobMemoryLimitBytes}.
 *   <li><b>Unpausable sources</b> (STREAM, PUB/SUB, Classic fanout) wait while {@code jobMemory >=
 *       jobMemoryLimitBytes} or {@code unpausableInUse >= effectiveLimit}.
 *   <li><b>Non-waiting permits</b> (2nd..Nth of 1:N, STREAM relay to same-host Actor, durable
 *       record becoming runnable again) use {@link #acquireImmediate(Origin)} and still count in
 *       queued jobs, job memory, and (when root source is unpausable) {@code unpausableInUse}.
 *   <li><b>Wait order</b> is a single host-wide order across eligible waiters, ordered by arrival
 *       sequence. Ineligible waiters keep their place without blocking eligible sources.
 * </ul>
 */
public final class ZLinkApplicationJobQueue implements AutoCloseable {
    public static final int DEFAULT_PAUSE_THRESHOLD_PERCENT = 80;
    public static final int DEFAULT_RESUME_THRESHOLD_PERCENT = 60;
    public static final long JOB_OVERHEAD_BYTES = 4096L;
    public static final long MAX_JOB_MEMORY_LIMIT_BYTES = 512L * 1024L * 1024L;
    private static final int JOB_MEMORY_LIMIT_DIVISOR = 20;
    private static final int PERCENT_SCALE = 100;
    private static final String CPU_AFFINITY_FIELD = "Cpus_allowed_list:";
    private static final String UNLIMITED_CPU_QUOTA = "max";
    private static final Logger LOGGER = Logger.getLogger(ZLinkApplicationJobQueue.class.getName());

    private static final Path PROC_STATUS = Path.of("/proc/self/status");
    private static final List<Path> CPUSET_PATHS =
            List.of(
                    Path.of("/sys/fs/cgroup/cpuset.cpus.effective"),
                    Path.of("/sys/fs/cgroup/cpuset/cpuset.cpus"));
    private static final Path CPU_MAX = Path.of("/sys/fs/cgroup/cpu.max");
    private static final Path CPU_QUOTA = Path.of("/sys/fs/cgroup/cpu/cpu.cfs_quota_us");
    private static final Path CPU_PERIOD = Path.of("/sys/fs/cgroup/cpu/cpu.cfs_period_us");

    // queuedState packing:
    // - Lower 24 bits: queuedApplicationJobs (up to 16,777,215)
    // - Upper 40 bits: jobMemoryBytes / 2 (up to 2 TiB - 2 B; charge is always even)
    // Waiting sources add >= 4 KiB per job and stop at the 512 MiB cap (~131K jobs below the cap),
    // so 24-bit count and 40-bit half-bytes leave ample headroom without overflow.
    private static final int QUEUED_COUNT_BITS = 24;
    private static final long QUEUED_COUNT_MASK = (1L << QUEUED_COUNT_BITS) - 1L;
    private static final long MAX_QUEUED_HALF_BYTES = (1L << (64 - QUEUED_COUNT_BITS)) - 1L;
    private static final long DEFAULT_CHARGE_HALF_BYTES_LONG = JOB_OVERHEAD_BYTES >>> 1;
    private static final int DEFAULT_CHARGE_HALF_BYTES = (int) DEFAULT_CHARGE_HALF_BYTES_LONG;
    private static final long MAX_UNSIGNED_INT = 0xFFFF_FFFFL;

    // unpausableSplit packing:
    // - Upper 32 bits: pre-reserved supply permits for UNPAUSABLE sources
    // - Lower 32 bits: queued jobs whose root source is UNPAUSABLE
    private static final long UNPAUSABLE_RESERVED_UNIT = 1L << 32;
    private static final long UNPAUSABLE_RESERVED_TO_QUEUED_DELTA = (-1L << 32) + 1L;
    private static final long UNPAUSABLE_QUEUED_MASK = 0xFFFF_FFFFL;

    private final Object lock = new Object();
    private final ZLinkApplicationJobQueueProfile configuredProfile;
    private final OptionalLong configuredManualMax;
    private final int configuredPauseThresholdPercent;
    private final int configuredResumeThresholdPercent;
    private final int effectiveProcessorCount;
    private final long effectiveLimit;
    private final long pausePermitCount;
    private final long resumePermitCount;
    private final LongSupplier nanoTime;
    private final ZLinkApplicationJobReceiveFlowController receiveFlow;
    private final ArrayDeque<Waiter> pausableWaiters = new ArrayDeque<>();
    private final ArrayDeque<Waiter> unpausableWaiters = new ArrayDeque<>();
    private final AtomicLong queuedState = new AtomicLong();
    private final AtomicLong unpausableSplit = new AtomicLong();
    private final AtomicLong peakPermitsInUse = new AtomicLong();
    private final AtomicLong peakJobMemoryBytes = new AtomicLong();
    private volatile long jobMemoryLimitBytes;
    private boolean jobMemoryLimitConfigured;
    // Dekker flag: true whenever close, any waiter, or PAUSED pressure requires slow path.
    private volatile boolean slowReleaseRequired;
    private long nextWaiterSequence;
    private long localWaiters;
    private boolean localBacklogLogged;
    private volatile ZLinkTelemetryOwner.Host telemetryHost;
    private long capacityWaitCount;
    private long capacityWaitDurationNanos;
    private long metricsEpoch;
    private long pressureTransitionSequence;
    private long pausedTransitionCount;
    private long runningTransitionCount;
    private ZLinkApplicationJobQueuePressureState pressureState =
            ZLinkApplicationJobQueuePressureState.RUNNING;
    private long pausedAtNanos = -1;
    private long cumulativePauseStartedAtNanos = -1;
    private long cumulativePauseDurationNanos;
    private long receiveFlowConfigurationFailureCount;
    private boolean closed;

    public ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueProfile profile,
            OptionalLong manualMax,
            ProcessorCandidates processorCandidates) {
        this(
                profile,
                manualMax,
                processorCandidates,
                DEFAULT_PAUSE_THRESHOLD_PERCENT,
                DEFAULT_RESUME_THRESHOLD_PERCENT,
                System::nanoTime,
                resolveJobMemoryLimitBytes(OptionalLong.empty(), Runtime.getRuntime().maxMemory()));
    }

    public ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueProfile profile,
            OptionalLong manualMax,
            ProcessorCandidates processorCandidates,
            int pauseThresholdPercent,
            int resumeThresholdPercent) {
        this(
                profile,
                manualMax,
                processorCandidates,
                pauseThresholdPercent,
                resumeThresholdPercent,
                System::nanoTime,
                resolveJobMemoryLimitBytes(OptionalLong.empty(), Runtime.getRuntime().maxMemory()));
    }

    ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueProfile profile,
            OptionalLong manualMax,
            ProcessorCandidates processorCandidates,
            LongSupplier nanoTime) {
        this(
                profile,
                manualMax,
                processorCandidates,
                DEFAULT_PAUSE_THRESHOLD_PERCENT,
                DEFAULT_RESUME_THRESHOLD_PERCENT,
                nanoTime,
                resolveJobMemoryLimitBytes(OptionalLong.empty(), Runtime.getRuntime().maxMemory()));
    }

    ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueProfile profile,
            OptionalLong manualMax,
            ProcessorCandidates processorCandidates,
            int pauseThresholdPercent,
            int resumeThresholdPercent,
            LongSupplier nanoTime) {
        this(
                profile,
                manualMax,
                processorCandidates,
                pauseThresholdPercent,
                resumeThresholdPercent,
                nanoTime,
                resolveJobMemoryLimitBytes(OptionalLong.empty(), Runtime.getRuntime().maxMemory()));
    }

    ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueProfile profile,
            OptionalLong manualMax,
            ProcessorCandidates processorCandidates,
            int pauseThresholdPercent,
            int resumeThresholdPercent,
            LongSupplier nanoTime,
            long jobMemoryLimitBytes) {
        ResolvedCapacity capacity = resolveCapacity(profile, manualMax, processorCandidates);
        validateThresholds(pauseThresholdPercent, resumeThresholdPercent);
        if (jobMemoryLimitBytes < 1L) {
            throw new IllegalArgumentException("jobMemoryLimitBytes must be positive");
        }
        this.configuredProfile = capacity.configuredProfile();
        this.configuredManualMax = capacity.configuredManualMax();
        this.configuredPauseThresholdPercent = pauseThresholdPercent;
        this.configuredResumeThresholdPercent = resumeThresholdPercent;
        this.effectiveProcessorCount = capacity.effectiveProcessorCount();
        this.effectiveLimit = capacity.effectiveLimit();
        this.pausePermitCount =
                ceilPercent(this.effectiveLimit, this.configuredPauseThresholdPercent);
        this.resumePermitCount =
                floorPercent(this.effectiveLimit, this.configuredResumeThresholdPercent);
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.jobMemoryLimitBytes = jobMemoryLimitBytes;
        this.receiveFlow = new ZLinkApplicationJobReceiveFlowController(this);
    }

    /**
     * Fixes the host job-memory limit once at startup from Core's resolved memory limit and {@link
     * Runtime#maxMemory()}. Subsequent calls are ignored.
     */
    public void configureJobMemoryLimitOnce(OptionalLong coreMemoryLimitBytes) {
        long resolved =
                resolveJobMemoryLimitBytes(coreMemoryLimitBytes, Runtime.getRuntime().maxMemory());
        synchronized (lock) {
            if (jobMemoryLimitConfigured) {
                return;
            }
            jobMemoryLimitConfigured = true;
            jobMemoryLimitBytes = resolved;
        }
    }

    public static long resolveJobMemoryLimitBytes(
            OptionalLong coreMemoryLimitBytes, long jvmMaxMemoryBytes) {
        long core =
                coreMemoryLimitBytes != null
                                && coreMemoryLimitBytes.isPresent()
                                && coreMemoryLimitBytes.getAsLong() > 0L
                        ? coreMemoryLimitBytes.getAsLong()
                        : 0L;
        long jvm =
                jvmMaxMemoryBytes > 0L && jvmMaxMemoryBytes != Long.MAX_VALUE
                        ? jvmMaxMemoryBytes
                        : 0L;
        long knownMin;
        if (core > 0L && jvm > 0L) {
            knownMin = Math.min(core, jvm);
        } else if (core > 0L) {
            knownMin = core;
        } else if (jvm > 0L) {
            knownMin = jvm;
        } else {
            return MAX_JOB_MEMORY_LIMIT_BYTES;
        }
        long fivePercent = knownMin / JOB_MEMORY_LIMIT_DIVISOR;
        if (fivePercent <= 0L) {
            return 1L;
        }
        return Math.min(fivePercent, MAX_JOB_MEMORY_LIMIT_BYTES);
    }

    public static long jobMemoryBytesForPayload(long payloadBytes) {
        if (payloadBytes < 0L) {
            throw new IllegalArgumentException("payloadBytes must not be negative");
        }
        long doubled = payloadBytes > Long.MAX_VALUE / 2L ? Long.MAX_VALUE : payloadBytes * 2L;
        return JOB_OVERHEAD_BYTES > Long.MAX_VALUE - doubled
                ? Long.MAX_VALUE
                : JOB_OVERHEAD_BYTES + doubled;
    }

    public long jobMemoryLimitBytes() {
        return jobMemoryLimitBytes;
    }

    public long jobMemoryBytes() {
        return jobMemoryBytes(queuedState.get());
    }

    public long peakJobMemoryBytes() {
        return peakJobMemoryBytes.get();
    }

    public long queuedApplicationJobs() {
        return queuedCount(queuedState.get());
    }

    public long unpausableInUse() {
        return unpausableInUse(unpausableSplit.get());
    }

    public long unpausableReserved() {
        return unpausableSplit.get() >>> 32;
    }

    public long unpausableQueued() {
        return unpausableSplit.get() & UNPAUSABLE_QUEUED_MASK;
    }

    public void bindTelemetryHost(ZLinkTelemetryOwner.Host host) {
        telemetryHost = Objects.requireNonNull(host, "host");
    }

    ZLinkTelemetryOwner.Host telemetryHost() {
        return telemetryHost;
    }

    public enum Origin {
        /** Pausable remote ingress (RouteMesh ROUTER-ROUTER, ClientServer Server ROUTER). */
        REMOTE,
        /** Same-host created job (local node/spot/actor send, request, publish first target). */
        LOCAL,
        /** Unpausable ingress (STREAM, PUB/SUB, Classic fanout). */
        UNPAUSABLE
    }

    public CompletionStage<Permit> acquire(Origin origin) {
        Objects.requireNonNull(origin, "origin");
        Permit fast = reserveAvailable(origin);
        if (fast != null) {
            return CompletableFuture.completedFuture(fast);
        }
        Grant firstGrant = null;
        ArrayList<Grant> extraGrants = null;
        CompletionStage<Permit> result = null;
        Permit immediate = null;
        long warning = 0;
        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new CancellationException("Application Job Queue is closed"));
            }
            if (peekOldestEligibleWaiterUnderLock() == null) {
                immediate = tryReserveUnderLock(origin);
            }
            if (immediate == null) {
                Waiter waiter =
                        new Waiter(
                                this,
                                null,
                                nanoTime.getAsLong(),
                                metricsEpoch,
                                origin,
                                nextWaiterSequence++);
                GrantPair granted = registerWaiterUnderLock(waiter);
                if (waiter.waiting()) warning = beginWaitUnderLock(waiter);
                firstGrant = granted.first();
                extraGrants = granted.extra();
                result = waiter.future;
            }
        }
        deliverGrants(firstGrant, extraGrants);
        if (warning != 0) logLocalBacklog(warning);
        return result != null ? result : CompletableFuture.completedFuture(immediate);
    }

    /**
     * Acquires a permit immediately without waiting on job memory or unpausable count. Used only
     * for already-in-memory work: 2nd..Nth jobs of 1:N fanout, STREAM relay to a same-host Actor,
     * and durable records becoming runnable again. Still counts in queued jobs, job memory, and
     * (when {@code origin == Origin.UNPAUSABLE}) {@code unpausableInUse}.
     */
    public Permit acquireImmediate(Origin origin) {
        Objects.requireNonNull(origin, "origin");
        if (!slowReleaseRequired) {
            boolean unpausable = origin == Origin.UNPAUSABLE;
            if (unpausable) {
                long after = unpausableSplit.addAndGet(UNPAUSABLE_RESERVED_UNIT);
                updateMax(peakPermitsInUse, queuedCount(queuedState.get()) + (after >>> 32));
            }
            if (!slowReleaseRequired) {
                return new Permit(this, unpausable);
            }
            if (unpausable) {
                synchronized (lock) {
                    if (closed) {
                        unpausableSplit.addAndGet(-UNPAUSABLE_RESERVED_UNIT);
                        throw new CancellationException("Application Job Queue is closed");
                    }
                    return new Permit(this, true);
                }
            }
        }
        synchronized (lock) {
            if (closed) {
                throw new CancellationException("Application Job Queue is closed");
            }
            return reserveUnboundedUnderLock(origin);
        }
    }

    /**
     * Posts publication to the destination FIFO on the reservation turn, including an immediate
     * grant. The post function must only enqueue the task, never run it inline. Its stage reports
     * destination rejection or shutdown so a dropped task returns its reservation.
     */
    public <T> CompletionStage<T> acquireAndPublish(
            Origin origin,
            Function<Runnable, CompletionStage<Void>> post,
            Function<Permit, CompletionStage<T>> publication) {
        return acquireAndPublish(origin, 0L, post, publication);
    }

    public <T> CompletionStage<T> acquireAndPublish(
            Origin origin,
            long payloadBytes,
            Function<Runnable, CompletionStage<Void>> post,
            Function<Permit, CompletionStage<T>> publication) {
        Objects.requireNonNull(post, "post");
        Objects.requireNonNull(publication, "publication");
        if (payloadBytes < 0L) {
            throw new IllegalArgumentException("payloadBytes must not be negative");
        }
        return acquire(
                origin,
                payloadBytes,
                post,
                acquisition -> {
                    CompletableFuture<T> completion =
                            new systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                                            .CancellationFuture<
                                    T>(null) {
                                @Override
                                protected void beforeCompletion(Throwable failure) {
                                    if (failure != null) {
                                        cancelWaiter(acquisition.waiter);
                                        acquisition.cancel(false);
                                    }
                                }

                                @Override
                                public boolean cancel(boolean mayInterruptIfRunning) {
                                    if (acquisition.cancel(mayInterruptIfRunning)) return true;
                                    return completeExceptionally(
                                            new java.util.concurrent.CompletionException(
                                                    new CancellationException()));
                                }
                            };
                    acquisition
                            .thenCompose(
                                    permit -> {
                                        permit.setPayloadBytes(payloadBytes);
                                        var published = publication.apply(permit);
                                        completion.whenComplete(
                                                (value, failure) -> {
                                                    if (failure != null)
                                                        published
                                                                .toCompletableFuture()
                                                                .cancel(false);
                                                });
                                        return published;
                                    })
                            .whenComplete(
                                    (value, failure) -> {
                                        if (failure == null) completion.complete(value);
                                        else completion.completeExceptionally(failure);
                                    });
                    return completion;
                });
    }

    private <T> T acquire(
            Origin origin,
            long payloadBytes,
            Function<Runnable, CompletionStage<Void>> post,
            Function<WaitFuture, T> registration) {
        Objects.requireNonNull(origin, "origin");
        T result;
        GrantPair granted = GrantPair.EMPTY;
        long warning = 0;
        synchronized (lock) {
            Waiter waiter =
                    new Waiter(
                            this,
                            post,
                            nanoTime.getAsLong(),
                            metricsEpoch,
                            origin,
                            nextWaiterSequence++);
            result = registration.apply(waiter.future);
            if (closed) {
                waiter.future.cancelFromQueue();
                return result;
            }
            granted = registerWaiterUnderLock(waiter);
            if (waiter.waiting()) warning = beginWaitUnderLock(waiter);
        }
        deliverGrants(granted.first(), granted.extra());
        if (warning != 0) logLocalBacklog(warning);
        return result;
    }

    /**
     * Reserves one permit for a receive owner without holding its thread while it waits.
     *
     * <p>Returns the permit when capacity is free now. Otherwise the owner joins the host FIFO,
     * this method returns {@code null}, and the owner ends its current turn. The grant runs {@code
     * resume} with the permit on {@code executor}. The owner keeps the acquisition until that task
     * starts, so close can return a grant even when shutdown drops the queued task. Queue close
     * ends the receive turn.
     */
    public Permit acquireOrResume(
            Executor executor,
            Consumer<Permit> resume,
            AtomicReference<CompletableFuture<Permit>> pending,
            Origin origin) {
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(resume, "resume");
        Objects.requireNonNull(pending, "pending");
        Permit immediate = reserveAvailable(origin);
        if (immediate != null) {
            return immediate;
        }
        CompletableFuture<Permit> acquisition = acquire(origin).toCompletableFuture();
        if (acquisition.isDone()) {
            try {
                return acquisition.join();
            } catch (CancellationException closedQueue) {
                return null;
            }
        }
        pending.set(acquisition);
        acquisition.whenComplete(
                (permit, failure) -> {
                    try {
                        executor.execute(
                                () -> {
                                    if (pending.compareAndSet(acquisition, null)) {
                                        resume.accept(permit);
                                    }
                                });
                    } catch (java.util.concurrent.RejectedExecutionException stopped) {
                        if (permit != null && pending.compareAndSet(acquisition, null)) {
                            permit.abandonReservation();
                        }
                    }
                });
        return null;
    }

    /**
     * Reserves one permit when capacity is free now and no older eligible waiter exists; otherwise
     * returns {@code null} without joining the FIFO. Uses a lock-free fast path when no waiter is
     * registered, queue is open, and pressure is RUNNING.
     */
    public Permit reserveAvailable(Origin origin) {
        Objects.requireNonNull(origin, "origin");
        if (!slowReleaseRequired && jobMemoryBytes(queuedState.get()) < jobMemoryLimitBytes) {
            if (origin != Origin.UNPAUSABLE) {
                return new Permit(this, false);
            }
            while (true) {
                long cur = unpausableSplit.get();
                if (unpausableInUse(cur) >= effectiveLimit) {
                    return null;
                }
                long next = cur + UNPAUSABLE_RESERVED_UNIT;
                if (unpausableSplit.compareAndSet(cur, next)) {
                    if (!slowReleaseRequired) {
                        updateMax(peakPermitsInUse, queuedCount(queuedState.get()) + (next >>> 32));
                        return new Permit(this, true);
                    }
                    // Raced with close/waiter registration: undo and re-check under lock.
                    GrantPair granted;
                    synchronized (lock) {
                        unpausableSplit.addAndGet(-UNPAUSABLE_RESERVED_UNIT);
                        granted = grantEligibleUnderLock();
                        updateSlowReleaseFlagUnderLock();
                    }
                    deliverGrants(granted.first(), granted.extra());
                    break;
                }
            }
        }
        synchronized (lock) {
            if (closed || peekOldestEligibleWaiterUnderLock() != null) {
                return null;
            }
            return tryReserveUnderLock(origin);
        }
    }

    /** Returns an unconsumed receive grant and cancels its FIFO wait when the owner closes. */
    public static void cancelPendingAcquire(AtomicReference<CompletableFuture<Permit>> pending) {
        CompletableFuture<Permit> waiting = pending.getAndSet(null);
        if (waiting != null) {
            waiting.thenAccept(
                    permit -> {
                        if (permit != null) {
                            permit.abandonReservation();
                        }
                    });
            waiting.cancel(false);
        }
    }

    /** Blocking bridge for dedicated receive-loop threads. */
    public Permit acquireBlocking(Origin origin) throws InterruptedException {
        CompletableFuture<Permit> future = acquire(origin).toCompletableFuture();
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            future.cancel(false);
            throw interrupted;
        } catch (java.util.concurrent.ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof CancellationException cancellation) {
                throw cancellation;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("Application Job Queue wait failed", cause);
        }
    }

    public Snapshot snapshot() {
        synchronized (lock) {
            long state = queuedState.get();
            long queued = queuedCount(state);
            long reserved = unpausableSplit.get() >>> 32;
            long waiting =
                    pausableWaiters.stream().filter(Waiter::waiting).count()
                            + unpausableWaiters.stream().filter(Waiter::waiting).count();
            return new Snapshot(
                    configuredProfile,
                    configuredManualMax,
                    configuredPauseThresholdPercent,
                    configuredResumeThresholdPercent,
                    effectiveProcessorCount,
                    effectiveLimit,
                    pausePermitCount,
                    resumePermitCount,
                    reserved,
                    queued,
                    reserved + queued,
                    peakPermitsInUse.get(),
                    pressureState,
                    currentPauseDurationUnderLock(),
                    waiting,
                    capacityWaitCount,
                    Duration.ofNanos(capacityWaitDurationNanos));
        }
    }

    public void resetMetrics() {
        synchronized (lock) {
            metricsEpoch = saturatingIncrement(metricsEpoch);
            long state = queuedState.get();
            long currentInUse = queuedCount(state) + (unpausableSplit.get() >>> 32);
            peakPermitsInUse.set(currentInUse);
            peakJobMemoryBytes.set(jobMemoryBytes(state));
            capacityWaitCount = 0;
            capacityWaitDurationNanos = 0;
            pausedTransitionCount = 0;
            runningTransitionCount = 0;
            cumulativePauseDurationNanos = 0;
            if (pressureState == ZLinkApplicationJobQueuePressureState.PAUSED) {
                cumulativePauseStartedAtNanos = nanoTime.getAsLong();
            }
            receiveFlowConfigurationFailureCount = 0;
        }
        publishPressureMetrics();
    }

    @Override
    public void close() {
        List<Waiter> cancelled = new ArrayList<>();
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            slowReleaseRequired = true;
            VarHandle.fullFence();
            // Fence registration and detach current targets at the same
            // linearization point as queue close. This only sets close flags;
            // each socket owner joins its registration before native close.
            receiveFlow.beginClose();
            drainCancelledOnClose(pausableWaiters, cancelled);
            drainCancelledOnClose(unpausableWaiters, cancelled);
        }
        cancelled.forEach(waiter -> waiter.future.cancelFromQueue());
    }

    private void drainCancelledOnClose(ArrayDeque<Waiter> queue, List<Waiter> cancelled) {
        while (!queue.isEmpty()) {
            Waiter waiter = queue.removeFirst();
            if (waiter.state != WaiterState.CANCELLED) {
                waiter.state = WaiterState.CANCELLED;
                recordWaitDurationUnderLock(waiter);
                cancelled.add(waiter);
            }
        }
    }

    public static ResolvedCapacity resolveCapacity(
            ZLinkApplicationJobQueueProfile profile,
            OptionalLong manualMax,
            ProcessorCandidates candidates) {
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(manualMax, "manualMax");
        Objects.requireNonNull(candidates, "candidates");
        int processors = candidates.minimumKnownPositive();
        if (manualMax.isPresent()) {
            long value = manualMax.getAsLong();
            if (value < 1 || value > Integer.MAX_VALUE) {
                throw new ZLinkConfigurationException(
                        "MaxQueuedApplicationJobs must be in 1..2147483647");
            }
            return new ResolvedCapacity(profile, manualMax, processors, value);
        }
        long effective;
        try {
            effective = Math.multiplyExact((long) processors, jobsPerProcessor(profile));
        } catch (ArithmeticException overflow) {
            throw new ZLinkConfigurationException(
                    "Application Job Queue capacity calculation overflowed", overflow);
        }
        if (effective < 1 || effective > Integer.MAX_VALUE) {
            throw new ZLinkConfigurationException(
                    "Application Job Queue capacity calculation exceeds 2147483647");
        }
        return new ResolvedCapacity(profile, manualMax, processors, effective);
    }

    public static ProcessorCandidates productionProcessorCandidates(Executor handlerExecutor) {
        int runtime = Math.max(1, Runtime.getRuntime().availableProcessors());
        Integer affinity = minimumPositive(readAffinityCount(), readCpusetCount());
        Integer quota = readQuotaCount();
        Integer executor = explicitExecutorMaximum(handlerExecutor);
        return new ProcessorCandidates(runtime, affinity, quota, executor);
    }

    private static long jobsPerProcessor(ZLinkApplicationJobQueueProfile profile) {
        return switch (profile) {
            case COMPACT -> 32L;
            case LOW_LATENCY -> 64L;
            case BALANCED -> 128L;
            case THROUGHPUT -> 256L;
        };
    }

    /** Registers a RouteMesh or ClientServer paired socket for receive flow. */
    public ZLinkApplicationJobReceiveFlowController.Registration registerReceiveFlowTarget(
            Consumer<systems.zlink.contracts.sockets.ReceiveFlowState> setter) {
        return receiveFlow.register(setter);
    }

    PressureSnapshot pressureSnapshot() {
        synchronized (lock) {
            return pressureSnapshotUnderLock();
        }
    }

    void recordReceiveFlowConfigurationFailure() {
        synchronized (lock) {
            receiveFlowConfigurationFailureCount =
                    saturatingIncrement(receiveFlowConfigurationFailureCount);
        }
        publishPressureMetrics();
    }

    private static long queuedCount(long state) {
        return state & QUEUED_COUNT_MASK;
    }

    private static long jobMemoryBytes(long state) {
        return (state >>> QUEUED_COUNT_BITS) << 1;
    }

    private static long unpausableInUse(long split) {
        return (split >>> 32) + (split & UNPAUSABLE_QUEUED_MASK);
    }

    private static long jobMemoryHalfBytesForPayload(long payloadBytes) {
        if (payloadBytes < 0L) {
            throw new IllegalArgumentException("payloadBytes must not be negative");
        }
        long maxSingle = Math.min(MAX_QUEUED_HALF_BYTES, MAX_UNSIGNED_INT);
        if (payloadBytes > maxSingle - DEFAULT_CHARGE_HALF_BYTES_LONG) {
            return maxSingle;
        }
        return DEFAULT_CHARGE_HALF_BYTES_LONG + payloadBytes;
    }

    private static void updateMax(AtomicLong peak, long candidate) {
        long current = peak.get();
        while (candidate > current) {
            if (peak.compareAndSet(current, candidate)) {
                return;
            }
            current = peak.get();
        }
    }

    private void updateSlowReleaseFlagUnderLock() {
        slowReleaseRequired =
                closed
                        || !pausableWaiters.isEmpty()
                        || !unpausableWaiters.isEmpty()
                        || pressureState != ZLinkApplicationJobQueuePressureState.RUNNING;
    }

    private PressureSnapshot evaluatePressureUnderLock() {
        long queued = queuedCount(queuedState.get());
        ZLinkApplicationJobQueuePressureState next = pressureState;
        if (pressureState == ZLinkApplicationJobQueuePressureState.RUNNING
                && queued >= pausePermitCount) {
            next = ZLinkApplicationJobQueuePressureState.PAUSED;
        } else if (pressureState == ZLinkApplicationJobQueuePressureState.PAUSED
                && queued <= resumePermitCount) {
            next = ZLinkApplicationJobQueuePressureState.RUNNING;
        }
        if (next == pressureState) {
            updateSlowReleaseFlagUnderLock();
            return null;
        }
        if (next == ZLinkApplicationJobQueuePressureState.PAUSED) {
            slowReleaseRequired = true;
            VarHandle.fullFence();
            if (queuedCount(queuedState.get()) <= resumePermitCount) {
                updateSlowReleaseFlagUnderLock();
                return null;
            }
        }
        long now = nanoTime.getAsLong();
        pressureState = next;
        pressureTransitionSequence = saturatingIncrement(pressureTransitionSequence);
        if (next == ZLinkApplicationJobQueuePressureState.PAUSED) {
            pausedTransitionCount = saturatingIncrement(pausedTransitionCount);
            pausedAtNanos = now;
            cumulativePauseStartedAtNanos = now;
        } else if (pausedAtNanos >= 0) {
            runningTransitionCount = saturatingIncrement(runningTransitionCount);
            cumulativePauseDurationNanos =
                    saturatingAdd(
                            cumulativePauseDurationNanos,
                            elapsedSince(cumulativePauseStartedAtNanos, now));
            pausedAtNanos = -1;
            cumulativePauseStartedAtNanos = -1;
        }
        updateSlowReleaseFlagUnderLock();
        return pressureSnapshotUnderLock();
    }

    private void notifyPressureTransition(PressureSnapshot transition) {
        if (transition != null) {
            receiveFlow.onPressureTransition(transition);
            publishPressureMetrics();
        }
    }

    private PressureSnapshot pressureSnapshotUnderLock() {
        return new PressureSnapshot(
                pressureTransitionSequence,
                pressureState,
                currentPauseDurationUnderLock(),
                cumulativePauseDurationUnderLock());
    }

    private Duration currentPauseDurationUnderLock() {
        return pressureState == ZLinkApplicationJobQueuePressureState.PAUSED && pausedAtNanos >= 0
                ? Duration.ofNanos(elapsedSince(pausedAtNanos, nanoTime.getAsLong()))
                : Duration.ZERO;
    }

    /** Internal metrics projection; public status deliberately omits counters. */
    public ZLinkApplicationJobQueuePressureMetrics pressureMetrics() {
        synchronized (lock) {
            return new ZLinkApplicationJobQueuePressureMetrics(
                    pressureState,
                    runningTransitionCount,
                    pausedTransitionCount,
                    currentPauseDurationUnderLock(),
                    cumulativePauseDurationUnderLock(),
                    receiveFlowConfigurationFailureCount);
        }
    }

    private Duration cumulativePauseDurationUnderLock() {
        if (pressureState != ZLinkApplicationJobQueuePressureState.PAUSED) {
            return Duration.ofNanos(cumulativePauseDurationNanos);
        }
        return Duration.ofNanos(
                saturatingAdd(
                        cumulativePauseDurationNanos,
                        elapsedSince(cumulativePauseStartedAtNanos, nanoTime.getAsLong())));
    }

    private void publishPressureMetrics() {
        ZLinkRuntimeMetrics.publishApplicationJobQueuePressure(pressureMetrics());
    }

    private static long elapsedSince(long startedAtNanos, long nowNanos) {
        return startedAtNanos < 0 || nowNanos <= startedAtNanos ? 0L : nowNanos - startedAtNanos;
    }

    private static void validateThresholds(int pause, int resume) {
        if (pause < 1 || pause > PERCENT_SCALE) {
            throw new ZLinkConfigurationException(
                    "ApplicationJobQueuePauseThresholdPercent must be in 1.." + PERCENT_SCALE);
        }
        if (resume < 0 || resume >= PERCENT_SCALE) {
            throw new ZLinkConfigurationException(
                    "ApplicationJobQueueResumeThresholdPercent must be in 0.."
                            + (PERCENT_SCALE - 1));
        }
        if (resume >= pause) {
            throw new ZLinkConfigurationException(
                    "ApplicationJobQueueResumeThresholdPercent must be less than"
                            + " ApplicationJobQueuePauseThresholdPercent");
        }
    }

    private static long ceilPercent(long value, int percent) {
        return Math.addExact(Math.multiplyExact(value, percent), PERCENT_SCALE - 1L)
                / PERCENT_SCALE;
    }

    private static long floorPercent(long value, int percent) {
        return Math.multiplyExact(value, percent) / PERCENT_SCALE;
    }

    /**
     * Single host-wide waiter selection order (spec 04 §3): returns the oldest waiting source whose
     * own admission condition is currently satisfied, without removing it. Ineligible waiters keep
     * their place and do not block eligible sources.
     */
    private Waiter peekOldestEligibleWaiterUnderLock() {
        if (closed || jobMemoryBytes(queuedState.get()) >= jobMemoryLimitBytes) {
            return null;
        }
        while (!pausableWaiters.isEmpty() && !pausableWaiters.peekFirst().waiting()) {
            pausableWaiters.removeFirst();
        }
        Waiter pausable = pausableWaiters.peekFirst();
        Waiter unpausable = null;
        if (unpausableInUse(unpausableSplit.get()) < effectiveLimit) {
            while (!unpausableWaiters.isEmpty() && !unpausableWaiters.peekFirst().waiting()) {
                unpausableWaiters.removeFirst();
            }
            unpausable = unpausableWaiters.peekFirst();
        }
        if (pausable == null) {
            return unpausable;
        }
        if (unpausable == null) {
            return pausable;
        }
        return pausable.arrivalSequence < unpausable.arrivalSequence ? pausable : unpausable;
    }

    /**
     * Single check-and-reserve under {@code lock}. Returns a new {@link Permit} if the queue is
     * open and {@code origin}'s admission condition holds, or {@code null} otherwise without
     * throwing. For {@link Origin#UNPAUSABLE}, the combined count is raised via CAS so it never
     * exceeds {@code effectiveLimit}.
     */
    private Permit tryReserveUnderLock(Origin origin) {
        if (closed || jobMemoryBytes(queuedState.get()) >= jobMemoryLimitBytes) {
            return null;
        }
        if (origin != Origin.UNPAUSABLE) {
            return new Permit(this, false);
        }
        while (true) {
            long cur = unpausableSplit.get();
            if (unpausableInUse(cur) >= effectiveLimit) {
                return null;
            }
            long next = cur + UNPAUSABLE_RESERVED_UNIT;
            if (unpausableSplit.compareAndSet(cur, next)) {
                updateMax(peakPermitsInUse, queuedCount(queuedState.get()) + (next >>> 32));
                return new Permit(this, true);
            }
        }
    }

    /**
     * The only way into the wait order. A waiter that stays in it raised the flag before the last
     * look at capacity: a release that read {@code false} returned its capacity before that look,
     * so the waiter is granted here, and any later release grants it. A waiter that capacity
     * already covers never raises the flag, so releases do not wait for its post.
     */
    private GrantPair registerWaiterUnderLock(Waiter waiter) {
        if (waiter.origin == Origin.UNPAUSABLE) {
            unpausableWaiters.addLast(waiter);
        } else {
            pausableWaiters.addLast(waiter);
        }
        if (!slowReleaseRequired) {
            // No other waiter exists, so this look grants this waiter or nothing.
            GrantPair granted = grantEligibleUnderLock();
            if (!waiter.waiting()) return granted;
        }
        slowReleaseRequired = true;
        VarHandle.fullFence();
        GrantPair granted = grantEligibleUnderLock();
        updateSlowReleaseFlagUnderLock();
        return granted;
    }

    /** Counts a waiter that registration did not grant. Returns the backlog size to warn about. */
    private long beginWaitUnderLock(Waiter waiter) {
        waiter.waitCounted = true;
        capacityWaitCount = saturatingIncrement(capacityWaitCount);
        return updateLocalWaitersUnderLock(waiter.origin, 1);
    }

    private Permit reserveUnboundedUnderLock(Origin origin) {
        boolean unpausable = origin == Origin.UNPAUSABLE;
        if (unpausable) {
            long after = unpausableSplit.addAndGet(UNPAUSABLE_RESERVED_UNIT);
            updateMax(peakPermitsInUse, queuedCount(queuedState.get()) + (after >>> 32));
        }
        return new Permit(this, unpausable);
    }

    private void queued(Permit permit, long payloadBytes, boolean overridePayload) {
        long halfBytes =
                overridePayload
                        ? jobMemoryHalfBytesForPayload(payloadBytes)
                        : Integer.toUnsignedLong(permit.chargeHalfBytes);
        if (!permit.beginQueueTransition()) {
            return;
        }
        if (overridePayload) {
            permit.chargeHalfBytes = (int) halfBytes;
        }
        boolean unpausable = permit.isUnpausable();
        if (unpausable) {
            unpausableSplit.addAndGet(UNPAUSABLE_RESERVED_TO_QUEUED_DELTA);
        }
        long delta = (halfBytes << QUEUED_COUNT_BITS) + 1L;
        long after = queuedState.addAndGet(delta);
        long before = after - delta;
        permit.completeQueueTransition();

        long afterQueued = queuedCount(after);
        long beforeQueued = queuedCount(before);
        updateMax(peakJobMemoryBytes, jobMemoryBytes(after));
        long reserved = unpausableSplit.get() >>> 32;
        updateMax(peakPermitsInUse, afterQueued + reserved);

        if (beforeQueued < pausePermitCount && afterQueued >= pausePermitCount) {
            PressureSnapshot transition;
            synchronized (lock) {
                transition = evaluatePressureUnderLock();
            }
            notifyPressureTransition(transition);
        }
    }

    /**
     * Adds the job memory of one ClientServer reply that waits for send space. It never waits and
     * never refuses: the handler already ran, and only new receives stop at the limit.
     */
    public void chargeWaitingReply(long payloadBytes) {
        long after =
                queuedState.addAndGet(
                        jobMemoryHalfBytesForPayload(payloadBytes) << QUEUED_COUNT_BITS);
        updateMax(peakJobMemoryBytes, jobMemoryBytes(after));
    }

    /** Returns the charge of {@link #chargeWaitingReply} and grants the sources it kept waiting. */
    public void releaseWaitingReply(long payloadBytes) {
        queuedState.addAndGet(-(jobMemoryHalfBytesForPayload(payloadBytes) << QUEUED_COUNT_BITS));
        if (!slowReleaseRequired) {
            return;
        }
        GrantPair granted;
        synchronized (lock) {
            granted = closed ? GrantPair.EMPTY : grantEligibleUnderLock();
            updateSlowReleaseFlagUnderLock();
        }
        deliverGrants(granted.first(), granted.extra());
    }

    private void release(Permit permit) {
        int previousState = permit.claimRelease();
        if (previousState == Permit.STATE_RELEASED) {
            return;
        }
        boolean unpausable = permit.isUnpausable();
        if (previousState == Permit.STATE_RESERVED) {
            if (!unpausable) {
                return;
            }
            boolean alreadySubtracted = false;
            if (!slowReleaseRequired) {
                unpausableSplit.addAndGet(-UNPAUSABLE_RESERVED_UNIT);
                if (!slowReleaseRequired) {
                    return;
                }
                alreadySubtracted = true;
            }
            GrantPair granted;
            synchronized (lock) {
                if (!alreadySubtracted) {
                    unpausableSplit.addAndGet(-UNPAUSABLE_RESERVED_UNIT);
                }
                granted = closed ? GrantPair.EMPTY : grantEligibleUnderLock();
                updateSlowReleaseFlagUnderLock();
            }
            deliverGrants(granted.first(), granted.extra());
            return;
        }
        long halfBytes = Integer.toUnsignedLong(permit.chargeHalfBytes);
        long stateDelta = -((halfBytes << QUEUED_COUNT_BITS) + 1L);
        boolean alreadySubtracted = false;
        if (!slowReleaseRequired) {
            if (unpausable) {
                unpausableSplit.addAndGet(-1L);
            }
            queuedState.addAndGet(stateDelta);
            if (!slowReleaseRequired) {
                return;
            }
            alreadySubtracted = true;
        }
        GrantPair granted;
        PressureSnapshot transition;
        synchronized (lock) {
            if (!alreadySubtracted) {
                if (unpausable) {
                    unpausableSplit.addAndGet(-1L);
                }
                queuedState.addAndGet(stateDelta);
            }
            granted = closed ? GrantPair.EMPTY : grantEligibleUnderLock();
            transition = evaluatePressureUnderLock();
            updateSlowReleaseFlagUnderLock();
        }
        notifyPressureTransition(transition);
        deliverGrants(granted.first(), granted.extra());
    }

    private void abandonReservation(Permit permit) {
        if ((permit.stateAndFlags & Permit.STATE_MASK) != Permit.STATE_RESERVED) {
            return;
        }
        if (!permit.isUnpausable()) {
            permit.claimAbandon();
            return;
        }
        if (!permit.claimAbandon()) {
            return;
        }
        boolean alreadySubtracted = false;
        if (!slowReleaseRequired) {
            unpausableSplit.addAndGet(-UNPAUSABLE_RESERVED_UNIT);
            if (!slowReleaseRequired) {
                return;
            }
            alreadySubtracted = true;
        }
        GrantPair granted;
        synchronized (lock) {
            if (!alreadySubtracted) {
                unpausableSplit.addAndGet(-UNPAUSABLE_RESERVED_UNIT);
            }
            granted = closed ? GrantPair.EMPTY : grantEligibleUnderLock();
            updateSlowReleaseFlagUnderLock();
        }
        deliverGrants(granted.first(), granted.extra());
    }

    private GrantPair grantEligibleUnderLock() {
        Grant first = null;
        ArrayList<Grant> extra = null;
        while (!closed) {
            Waiter waiter = peekOldestEligibleWaiterUnderLock();
            if (waiter == null) {
                break;
            }
            if (waiter.state != WaiterState.WAITING) {
                if (waiter.origin == Origin.UNPAUSABLE) {
                    unpausableWaiters.removeFirst();
                } else {
                    pausableWaiters.removeFirst();
                }
                continue;
            }
            Permit permit = tryReserveUnderLock(waiter.origin);
            if (permit == null) {
                break;
            }
            if (waiter.origin == Origin.UNPAUSABLE) {
                unpausableWaiters.removeFirst();
            } else {
                pausableWaiters.removeFirst();
            }
            waiter.state = WaiterState.GRANTED;
            recordWaitDurationUnderLock(waiter);
            waiter.permit = permit;
            Grant grant = new Grant(waiter, permit);
            if (waiter.post != null) {
                // Only post here. The destination FIFO runs publication after this reservation
                // turn, in the same order as the grants.
                try {
                    waiter.post
                            .apply(() -> deliverGrant(grant))
                            .whenComplete(
                                    (ignored, failure) -> {
                                        if (failure != null) {
                                            permit.abandonReservation();
                                            waiter.future.completeExceptionally(failure);
                                        }
                                    });
                } catch (java.util.concurrent.RejectedExecutionException stopped) {
                    permit.abandonReservation();
                    waiter.future.completeExceptionally(stopped);
                }
            } else {
                if (first == null) {
                    first = grant;
                } else {
                    if (extra == null) extra = new ArrayList<>();
                    extra.add(grant);
                }
            }
        }
        return first == null ? GrantPair.EMPTY : new GrantPair(first, extra);
    }

    private static void deliverGrants(Grant first, ArrayList<Grant> extra) {
        if (first != null) {
            deliverGrant(first);
        }
        if (extra != null) {
            for (int i = 0; i < extra.size(); i++) {
                deliverGrant(extra.get(i));
            }
        }
    }

    private static void deliverGrant(Grant grant) {
        if (!grant.waiter.future.complete(grant.permit)) {
            grant.permit.close();
        }
    }

    private void cancelWaiter(Waiter waiter) {
        Permit granted = null;
        synchronized (lock) {
            if (waiter.state == WaiterState.WAITING) {
                waiter.state = WaiterState.CANCELLED;
                if (waiter.origin == Origin.UNPAUSABLE) {
                    unpausableWaiters.remove(waiter);
                } else {
                    pausableWaiters.remove(waiter);
                }
                recordWaitDurationUnderLock(waiter);
            } else if (waiter.state == WaiterState.GRANTED) {
                waiter.state = WaiterState.CANCELLED;
                granted = waiter.permit;
            }
            updateSlowReleaseFlagUnderLock();
        }
        if (granted != null) {
            granted.close();
        }
    }

    private long updateLocalWaitersUnderLock(Origin origin, int delta) {
        if (origin != Origin.LOCAL) return 0;
        localWaiters += delta;
        if (localWaiters == 0) localBacklogLogged = false;
        if (!localBacklogLogged && localWaiters > effectiveLimit) {
            localBacklogLogged = true;
            return localWaiters;
        }
        return 0;
    }

    private void logLocalBacklog(long count) {
        ZLinkTelemetryOwner.logParameters(
                telemetryHost,
                LOGGER,
                Level.WARNING,
                "zlink.runtime.host.local_job_backlog_exceeded source_kind=host"
                        + " source_name=zlink.runtime.host local_waiters={0} effective_maximum={1}",
                count,
                effectiveLimit);
    }

    private void recordWaitDurationUnderLock(Waiter waiter) {
        if (!waiter.waitCounted) {
            return;
        }
        waiter.waitCounted = false;
        updateLocalWaitersUnderLock(waiter.origin, -1);
        if (waiter.metricsEpoch != metricsEpoch) {
            return;
        }
        long elapsed = Math.max(0L, nanoTime.getAsLong() - waiter.startedAtNanos);
        capacityWaitDurationNanos = saturatingAdd(capacityWaitDurationNanos, elapsed);
    }

    private static long saturatingIncrement(long value) {
        return value == Long.MAX_VALUE ? value : value + 1;
    }

    private static long saturatingAdd(long left, long right) {
        if (right <= 0) {
            return left;
        }
        return left > Long.MAX_VALUE - right ? Long.MAX_VALUE : left + right;
    }

    private static Integer explicitExecutorMaximum(Executor executor) {
        if (executor instanceof ThreadPoolExecutor pool) {
            return positiveOrNull(pool.getMaximumPoolSize());
        }
        if (executor instanceof ForkJoinPool pool) {
            return positiveOrNull(pool.getParallelism());
        }
        return null;
    }

    private static Integer readAffinityCount() {
        try {
            for (String line : Files.readAllLines(PROC_STATUS)) {
                if (line.startsWith(CPU_AFFINITY_FIELD)) {
                    return parseCpuList(line.substring(line.indexOf(':') + 1));
                }
            }
        } catch (IOException | RuntimeException ignored) {
        }
        return null;
    }

    private static Integer readCpusetCount() {
        Integer minimum = null;
        for (Path path : CPUSET_PATHS) {
            try {
                Integer count = parseCpuList(Files.readString(path));
                minimum = minimumPositive(minimum, count);
            } catch (IOException | RuntimeException ignored) {
            }
        }
        return minimum;
    }

    private static Integer readQuotaCount() {
        try {
            String[] fields = Files.readString(CPU_MAX).trim().split("\\s+");
            if (fields.length >= 2 && !UNLIMITED_CPU_QUOTA.equals(fields[0])) {
                return quotaCount(Long.parseLong(fields[0]), Long.parseLong(fields[1]));
            }
        } catch (IOException | RuntimeException ignored) {
        }
        try {
            return quotaCount(
                    Long.parseLong(Files.readString(CPU_QUOTA).trim()),
                    Long.parseLong(Files.readString(CPU_PERIOD).trim()));
        } catch (IOException | RuntimeException ignored) {
            return null;
        }
    }

    private static Integer quotaCount(long quota, long period) {
        if (quota <= 0 || period <= 0) {
            return null;
        }
        long value = Math.max(1L, quota / period);
        return value > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) value;
    }

    private static Integer parseCpuList(String value) {
        long count = 0;
        for (String part : value.trim().split(",")) {
            if (part.isBlank()) {
                continue;
            }
            String[] bounds = part.trim().split("-");
            long first = Long.parseLong(bounds[0]);
            long last = bounds.length == 1 ? first : Long.parseLong(bounds[1]);
            if (first < 0 || last < first) {
                return null;
            }
            count = Math.addExact(count, last - first + 1);
        }
        return count <= 0 ? null : count > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) count;
    }

    private static Integer minimumPositive(Integer left, Integer right) {
        if (left == null || left <= 0) {
            return positiveOrNull(right);
        }
        if (right == null || right <= 0) {
            return left;
        }
        return Math.min(left, right);
    }

    private static Integer positiveOrNull(Integer value) {
        return value == null || value <= 0 ? null : value;
    }

    public record ProcessorCandidates(
            Integer runtimeConstrainedLogicalCount,
            Integer affinityOrCpusetCount,
            Integer quotaCount,
            Integer explicitExecutorMaximum) {
        int minimumKnownPositive() {
            int minimum = Integer.MAX_VALUE;
            boolean found = false;
            for (Integer candidate :
                    new Integer[] {
                        runtimeConstrainedLogicalCount,
                        affinityOrCpusetCount,
                        quotaCount,
                        explicitExecutorMaximum
                    }) {
                if (candidate != null && candidate > 0) {
                    minimum = Math.min(minimum, candidate);
                    found = true;
                }
            }
            return found ? minimum : 1;
        }
    }

    public record ResolvedCapacity(
            ZLinkApplicationJobQueueProfile configuredProfile,
            OptionalLong configuredManualMax,
            int effectiveProcessorCount,
            long effectiveLimit) {}

    public record Snapshot(
            ZLinkApplicationJobQueueProfile configuredProfile,
            OptionalLong configuredManualMax,
            int configuredPauseThresholdPercent,
            int configuredResumeThresholdPercent,
            long effectiveProcessorCount,
            long effectiveMaxQueuedApplicationJobs,
            long pausePermitCount,
            long resumePermitCount,
            long reservedSupplyPermits,
            long queuedApplicationJobs,
            long permitsInUse,
            long peakPermitsInUse,
            ZLinkApplicationJobQueuePressureState pressureState,
            Duration currentPauseDuration,
            long capacityWaiters,
            long capacityWaitCount,
            Duration capacityWaitDuration) {}

    record PressureSnapshot(
            long sequence,
            ZLinkApplicationJobQueuePressureState pressureState,
            Duration currentPauseDuration,
            Duration cumulativePauseDuration) {}

    public static final class Permit implements AutoCloseable {
        private static final int STATE_MASK = 0x3;
        private static final int STATE_RESERVED = 0;
        private static final int STATE_QUEUING = 1;
        private static final int STATE_QUEUED = 2;
        private static final int STATE_RELEASED = 3;
        private static final int FLAG_UNPAUSABLE = 1 << 2;

        private static final VarHandle STATE;

        static {
            try {
                STATE =
                        MethodHandles.lookup()
                                .findVarHandle(Permit.class, "stateAndFlags", int.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        private final ZLinkApplicationJobQueue owner;
        private volatile int stateAndFlags;
        // Unsigned half-bytes (charge = 2 * chargeHalfBytes); 2048 means 4 KiB overhead + 0
        // payload.
        private int chargeHalfBytes = DEFAULT_CHARGE_HALF_BYTES;

        private Permit(ZLinkApplicationJobQueue owner, boolean unpausable) {
            this.owner = owner;
            this.stateAndFlags = unpausable ? FLAG_UNPAUSABLE : STATE_RESERVED;
        }

        ZLinkApplicationJobQueue owner() {
            return owner;
        }

        boolean isUnpausable() {
            return (stateAndFlags & FLAG_UNPAUSABLE) != 0;
        }

        long payloadBytes() {
            long half = Integer.toUnsignedLong(chargeHalfBytes);
            return half <= DEFAULT_CHARGE_HALF_BYTES_LONG
                    ? 0L
                    : half - DEFAULT_CHARGE_HALF_BYTES_LONG;
        }

        /** Records already-known payload bytes before the job enters its owner queue. */
        public void setPayloadBytes(long payloadBytes) {
            if ((stateAndFlags & STATE_MASK) == STATE_RESERVED) {
                chargeHalfBytes = (int) jobMemoryHalfBytesForPayload(payloadBytes);
            }
        }

        private boolean beginQueueTransition() {
            while (true) {
                int current = stateAndFlags;
                if ((current & STATE_MASK) != STATE_RESERVED) {
                    return false;
                }
                int next = (current & ~STATE_MASK) | STATE_QUEUING;
                if (STATE.compareAndSet(this, current, next)) {
                    return true;
                }
            }
        }

        private void completeQueueTransition() {
            int next = (stateAndFlags & ~STATE_MASK) | STATE_QUEUED;
            STATE.setRelease(this, next);
        }

        private boolean claimAbandon() {
            while (true) {
                int current = stateAndFlags;
                if ((current & STATE_MASK) != STATE_RESERVED) {
                    return false;
                }
                int next = (current & ~STATE_MASK) | STATE_RELEASED;
                if (STATE.compareAndSet(this, current, next)) {
                    return true;
                }
            }
        }

        private int claimRelease() {
            while (true) {
                int current = stateAndFlags;
                int state = current & STATE_MASK;
                if (state == STATE_RELEASED) {
                    return STATE_RELEASED;
                }
                if (state == STATE_QUEUING) {
                    Thread.onSpinWait();
                    continue;
                }
                int next = (current & ~STATE_MASK) | STATE_RELEASED;
                if (STATE.compareAndSet(this, current, next)) {
                    return state;
                }
            }
        }

        /** Transfers this receive reservation to one queued application job. */
        public void queued() {
            owner.queued(this, 0L, false);
        }

        /** Transfers this receive reservation with the given payload byte count. */
        public void queued(long payloadBytes) {
            owner.queued(this, payloadBytes, true);
        }

        /** Returns capacity immediately before the handler's first instruction. */
        public void handlerStarted() {
            owner.release(this);
        }

        /**
         * Returns an ingress reservation only when no Framework queue accepted it. Once
         * transferred, the queued job owns the permit until handler entry or terminal cleanup.
         */
        public void abandonReservation() {
            owner.abandonReservation(this);
        }

        @Override
        public void close() {
            owner.release(this);
        }
    }

    private enum WaiterState {
        WAITING,
        GRANTED,
        CANCELLED
    }

    private static final class Waiter {
        private final Origin origin;
        private final long arrivalSequence;
        private final long startedAtNanos;
        private final long metricsEpoch;
        private final WaitFuture future;
        private final Function<Runnable, CompletionStage<Void>> post;
        private WaiterState state = WaiterState.WAITING;
        private Permit permit;
        private boolean waitCounted;

        private Waiter(
                ZLinkApplicationJobQueue owner,
                Function<Runnable, CompletionStage<Void>> post,
                long startedAtNanos,
                long metricsEpoch,
                Origin origin,
                long arrivalSequence) {
            this.origin = origin;
            this.arrivalSequence = arrivalSequence;
            this.post = post;
            this.startedAtNanos = startedAtNanos;
            this.metricsEpoch = metricsEpoch;
            this.future = new WaitFuture(owner, this);
        }

        private boolean waiting() {
            return state == WaiterState.WAITING;
        }
    }

    private static final class WaitFuture
            extends systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                            .CancellationFuture<
                    Permit> {
        private final ZLinkApplicationJobQueue owner;
        private final Waiter waiter;

        private WaitFuture(ZLinkApplicationJobQueue owner, Waiter waiter) {
            super(null);
            this.owner = owner;
            this.waiter = waiter;
        }

        @Override
        protected void beforeCompletion(Throwable failure) {
            if (failure != null) owner.cancelWaiter(waiter);
        }

        private void cancelFromQueue() {
            cancel(false);
        }
    }

    private record Grant(Waiter waiter, Permit permit) {}

    private record GrantPair(Grant first, ArrayList<Grant> extra) {
        private static final GrantPair EMPTY = new GrantPair(null, null);
    }
}
