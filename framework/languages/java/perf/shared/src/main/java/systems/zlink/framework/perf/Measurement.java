package systems.zlink.framework.perf;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.stream.connector.ZLinkStreamErrorCode;
import systems.zlink.stream.connector.ZLinkStreamException;

import java.lang.management.ManagementFactory;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

// Application cohort accounting only (§4, §13, §14). No socket state, retry, transport polling or
// completion pump.
// The window, reset epoch, in-flight slots and outcome counters of one process live here; every
// scenario reports its
// operations through beginOperation/completeOperation and reads nothing from the Framework's
// internals.
public final class Measurement {
    private static final ExecutorService PHASES =
            Executors.newCachedThreadPool(
                    runnable -> {
                        Thread thread = new Thread(runnable, "perf-phase");
                        thread.setDaemon(true);
                        return thread;
                    });

    private static final String[] DIRECTIONS = {"request", "send", "reply", "event"};

    private record PhaseWindow(
            String phase, String resetSeq, long start, long end, boolean sealed) {
        boolean contains(long ticks) {
            return start != 0 && ticks >= start && ticks < end;
        }
    }

    private abstract static class CounterLhsPad {
        long p0, p1, p2, p3, p4, p5, p6, p7;
    }

    private abstract static class CounterFields extends CounterLhsPad {
        final ReentrantLock lock = new ReentrantLock();
        long sent;
        long completed;
        long inflightArea;
        BigInteger bigInflightArea;
        final long[] directional = new long[DIRECTIONS.length];
        final Histogram latency = new Histogram();
    }

    private static final class ThreadCounters extends CounterFields {
        long q0, q1, q2, q3, q4, q5, q6, q7;

        void addInflightArea(long delta) {
            if (bigInflightArea == null) {
                long next = inflightArea + delta;
                if (((inflightArea ^ next) & (delta ^ next)) < 0) {
                    bigInflightArea =
                            BigInteger.valueOf(inflightArea).add(BigInteger.valueOf(delta));
                } else {
                    inflightArea = next;
                }
            } else {
                bigInflightArea = bigInflightArea.add(BigInteger.valueOf(delta));
            }
        }

        BigInteger inflightAreaValue() {
            return bigInflightArea != null ? bigInflightArea : BigInteger.valueOf(inflightArea);
        }

        void clear() {
            sent = 0;
            completed = 0;
            inflightArea = 0;
            bigInflightArea = null;
            Arrays.fill(directional, 0L);
            latency.clear();
        }
    }

    private static int shardArraySize(int processors) {
        int target = Math.max(1, processors) * 4;
        int size = 1;
        while (size < target) {
            size <<= 1;
        }
        return size;
    }

    private ThreadCounters currentShard() {
        long id = Thread.currentThread().threadId();
        // SplitMix64 finalizer spreads sequential platform and virtual thread IDs across buckets.
        id ^= id >>> 30;
        id *= 0xbf58476d1ce4e5b9L;
        id ^= id >>> 27;
        id *= 0x94d049bb133111ebL;
        id ^= id >>> 31;
        return shards[(int) (id & shardMask)];
    }

    // With gate held, lock every shard in fixed array order. Writers lock only their selected
    // shard and never acquire gate while holding a shard lock.
    private void lockAllShards() {
        for (int i = 0; i < shards.length; i++) {
            shards[i].lock.lock();
        }
    }

    private void unlockAllShards() {
        for (int i = shards.length - 1; i >= 0; i--) {
            shards[i].lock.unlock();
        }
    }

    private static int directionIndex(String direction) {
        return switch (direction) {
            case "request" -> 0;
            case "send" -> 1;
            case "reply" -> 2;
            case "event" -> 3;
            default -> throw new IllegalArgumentException("Unknown direction: " + direction);
        };
    }

    private final Object gate = new Object();
    private final Object errorGate = new Object();
    private final AtomicBoolean firstSendProbeRecorded = new AtomicBoolean();
    private final RoleConfig config;
    private final boolean primary;
    private final ProcessSampler sampler = new ProcessSampler();
    private final ThreadCounters[] shards;
    private final int shardMask;
    private final Map<String, Long> errorCounts = new HashMap<>();
    private final Map<String, Long> byKind = new LinkedHashMap<>();
    private final Map<String, Long> harness = new LinkedHashMap<>();
    private final Map<String, Long> language = new LinkedHashMap<>();
    private final List<Object> errors = new ArrayList<>();
    private final List<Object> publicStateSamples = new ArrayList<>();
    private final AtomicLong inflight = new AtomicLong();
    private final AtomicLong activeHandlers = new AtomicLong();
    private final AtomicLong maxInflight = new AtomicLong();
    private volatile PhaseWindow current = new PhaseWindow("setup", "0", 0, 0, false);
    private volatile boolean drainWaiterPresent;
    private String startUnix;
    private String endUnix;
    private ResetReply resetAck;
    private final Map<String, PerfTriggerReply> starts = new HashMap<>();
    private CompletableFuture<Void> phaseTask = CompletableFuture.completedFuture(null);
    private CompletableFuture<Void> operationsDrained;
    private final PayloadPattern pattern;

    // A scenario's own counters: cleared with the window at reset, and added to every snapshot
    // (family metrics, §14).
    private volatile Runnable onReset;
    private volatile Consumer<PerfSnapshot> enrichSnapshot;
    private volatile Supplier<Object> samplePublicState;
    private volatile boolean finalSnapshot;
    private volatile long connected;
    private volatile long connectionFailures;
    private volatile List<Object> setupEvidence = List.of();
    // The typed messages this scenario's measured path carries, one serializedMessageBytes row each
    // (§15.2).
    private volatile List<String[]> messageTypes =
            List.of(
                    new String[] {"request", "PerfEchoRequest"},
                    new String[] {"reply", "PerfEchoReply"});

    public Measurement(RoleConfig config, boolean primary) {
        this.config = config;
        this.primary = primary;
        this.pattern = new PayloadPattern(config.workload().payloadSize());
        // Load histogram bounds during construction so class initialization never runs inside a
        // measured window.
        if (Histogram.BOUNDS.length == 0) {
            throw new IllegalStateException("histogram-bounds.json is empty");
        }
        int shardCount = shardArraySize(Runtime.getRuntime().availableProcessors());
        this.shards = new ThreadCounters[shardCount];
        this.shardMask = shardCount - 1;
        for (int i = 0; i < shardCount; i++) {
            this.shards[i] = new ThreadCounters();
        }
    }

    int shardCount() {
        return shards.length;
    }

    public RoleConfig config() {
        return config;
    }

    public PayloadPattern pattern() {
        return pattern;
    }

    public String phase() {
        return current.phase();
    }

    public String resetSeq() {
        return current.resetSeq();
    }

    public long endTicks() {
        return current.end();
    }

    /**
     * The deadline for every public call owned by this measurement, in its monotonic clock domain.
     */
    public long callDeadlineTicks() {
        return callDeadlineTicks(PerfClock.now());
    }

    private long callDeadlineTicks(long nowTicks) {
        long phaseEnd = current.end();
        return phaseEnd == 0
                ? nowTicks + TimeUnit.MILLISECONDS.toNanos(config.workload().setupTimeoutMs())
                : phaseEnd + TimeUnit.MILLISECONDS.toNanos(config.workload().drainTimeoutMs());
    }

    /**
     * A local driver wraps the measured call and gets one additional drain interval to observe its
     * result.
     */
    public Duration callTimeout() {
        return callTimeout(false);
    }

    public Duration callTimeout(boolean localDriver) {
        long now = PerfClock.now();
        long remaining = Math.max(1L, callDeadlineTicks(now) - now);
        Duration timeout = Duration.ofNanos(remaining);
        return localDriver ? timeout.plusMillis(config.workload().drainTimeoutMs()) : timeout;
    }

    /** §5.2 deadline for this measurement's current phase using the caller's issue tick. */
    public Duration callTimeoutFrom(long issuedTicks) {
        return Duration.ofNanos(Math.max(1L, callDeadlineTicks(issuedTicks) - issuedTicks));
    }

    private boolean isDrained() {
        return inflight.get() == 0 && activeHandlers.get() == 0;
    }

    /**
     * Completes when all submitted operations and active handlers have finished.
     */
    public CompletableFuture<Void> operationsDrained() {
        synchronized (gate) {
            lockAllShards();
            try {
                if (isDrained()) {
                    return CompletableFuture.completedFuture(null);
                }
                if (operationsDrained == null) {
                    operationsDrained = new CompletableFuture<>();
                }
                drainWaiterPresent = true;
                return operationsDrained;
            } finally {
                unlockAllShards();
            }
        }
    }

    private void notifyDrained() {
        CompletableFuture<Void> drained;
        synchronized (gate) {
            if (!isDrained() || operationsDrained == null) {
                return;
            }
            drained = operationsDrained;
            operationsDrained = null;
            drainWaiterPresent = false;
        }
        drained.complete(null);
    }

    private void updateMaxInflight(long pending) {
        long peak = maxInflight.get();
        while (pending > peak && !maxInflight.compareAndSet(peak, pending)) {
            peak = maxInflight.get();
        }
    }

    public CompletableFuture<Void> phaseTask() {
        synchronized (gate) {
            return phaseTask;
        }
    }

    public boolean canIssue() {
        PhaseWindow window = current;
        return !window.sealed() && window.contains(PerfClock.now());
    }

    /**
     * The owning process's measured or warmup window is half-open: {@code start <= ticks < end}.
     */
    public boolean windowContainsTicks(long ticks) {
        return current.contains(ticks);
    }

    /**
     * The connector range assigned by the runner's q/r split, shared by load and connection
     * metrics.
     */
    public record ConnectionRange(int first, int count) {}

    public ConnectionRange connectionRange() {
        RoleConfig.Workload workload = config.workload();
        if (!"client".equals(config.role()) || workload.connections() == null) {
            return null;
        }
        int quotient = workload.connections() / workload.clientCount();
        int remainder = workload.connections() % workload.clientCount();
        int first = config.roleInstance() * quotient + Math.min(config.roleInstance(), remainder);
        int count = quotient + (config.roleInstance() < remainder ? 1 : 0);
        return new ConnectionRange(first, count);
    }

    public boolean hasErrors() {
        synchronized (errorGate) {
            return !byKind.isEmpty() || !harness.isEmpty() || !language.isEmpty();
        }
    }

    public List<Object> errorEvidence() {
        synchronized (errorGate) {
            return List.copyOf(errors);
        }
    }

    public void connected(long value) {
        connected = value;
    }

    public void connectionFailures(long value) {
        connectionFailures = value;
    }

    public List<Object> setupEvidence() {
        return setupEvidence;
    }

    public void setupEvidence(List<Object> evidence) {
        setupEvidence = List.copyOf(evidence);
    }

    public void recordFirstSendProbe(String correlationId) {
        if (firstSendProbeRecorded.get() || !firstSendProbeRecorded.compareAndSet(false, true)) {
            return;
        }
        setupEvidence(List.of(Evidence.of("typedProbeSend", "Channel send handler", correlationId)));
    }

    public void samplePublicState(Supplier<Object> sampler) {
        samplePublicState = sampler;
    }

    public void onReset(Runnable action) {
        onReset = action;
    }

    public void enrichSnapshot(Consumer<PerfSnapshot> action) {
        enrichSnapshot = action;
    }

    /** True only while the runner reads the final snapshot of a phase. */
    public boolean finalSnapshot() {
        return finalSnapshot;
    }

    public void finalSnapshot(boolean value) {
        finalSnapshot = value;
    }

    public void messageTypes(List<String[]> types) {
        messageTypes = types;
    }

    public PerfEchoRequest request(int stream, long sequence, boolean probe) {
        PhaseWindow window = current;
        String currentReset = window.resetSeq();
        boolean warmup = probe || "warmup".equals(window.phase());
        String name = warmup ? "warmup" : "measured";
        return new PerfEchoRequest(
                config.runId(),
                config.cellId(),
                probe ? "0" : currentReset,
                name,
                stream,
                DecimalText.of(sequence),
                config.cellId() + "/" + name + "/" + stream + "/" + sequence,
                DecimalText.of(PerfClock.now()),
                PerfClock.DOMAIN,
                null,
                null,
                pattern.base64());
    }

    /** A send/send request names its return address (§10.4, §10.6); an echo request names none. */
    public void validateRequest(
            PerfEchoRequest request, String returnChannel, String returnSpotId) {
        if (!config.runId().equals(request.runId())
                || !config.cellId().equals(request.cellId())
                || request.clientId() < 0
                || !("warmup".equals(request.phase()) || "measured".equals(request.phase()))
                || !java.util.Objects.equals(request.returnSpotId(), returnSpotId)
                || !java.util.Objects.equals(request.returnChannel(), returnChannel)
                || !(request.cellId()
                                + "/"
                                + request.phase()
                                + "/"
                                + request.clientId()
                                + "/"
                                + request.sequence())
                        .equals(request.correlationId())
                || request.clockDomainId() == null
                || request.clockDomainId().isEmpty()) {
            throw new PerfValidationException(
                    "IdentityMismatch", "Request identity does not match the cell.");
        }
        DecimalText.u64(request.sequence());
        DecimalText.i64(request.sentTicks());
        long seq = DecimalText.u64(request.resetSeq());
        if ("warmup".equals(request.phase())
                ? seq != 0
                : seq == 0 || !request.resetSeq().equals(resetSeq())) {
            throw new PerfValidationException(
                    "PhaseMismatch", "Request reset sequence does not match the phase.");
        }
        pattern.validate(request.payload());
    }

    public void validateRequest(PerfEchoRequest request) {
        validateRequest(request, null, null);
    }

    public PerfTriggerReply start(
            PerfTriggerRequest trigger, Supplier<CompletionStage<Void>> workload) {
        synchronized (gate) {
            PhaseWindow window = current;
            String resetSeq = window.resetSeq();
            if (!config.runId().equals(trigger.runId())
                    || !config.cellId().equals(trigger.cellId())
                    || !("warmup".equals(trigger.phase()) || "measured".equals(trigger.phase()))
                    || !trigger.resetSeq().equals(resetSeq)
                    || ("warmup".equals(trigger.phase())
                            ? !"0".equals(resetSeq)
                            : "0".equals(resetSeq))) {
                return ack(trigger, false, "rejected", "Identity, resetSeq or phase is invalid.");
            }
            String key = trigger.phase() + "/" + trigger.resetSeq();
            PerfTriggerReply previous = starts.get(key);
            if (previous != null) {
                return previous.withState("alreadyStarted");
            }
            lockAllShards();
            try {
                if (!phaseTask.isDone()
                        || !isDrained()
                        || ("warmup".equals(trigger.phase())
                                ? !"setup".equals(window.phase())
                                : !"reset".equals(window.phase()))) {
                    return ack(
                            trigger,
                            false,
                            "rejected",
                            "Previous phase has not drained and reset.");
                }
                long start = PerfClock.now();
                double seconds =
                        "warmup".equals(trigger.phase())
                                ? config.workload().warmupSeconds()
                                : config.workload().durationSeconds();
                long end = Math.addExact(start, (long) (seconds * 1e9));
                current = new PhaseWindow(trigger.phase(), resetSeq, start, end, false);
                startUnix = PerfClock.unixMs();
                sampler.start();
                PerfTriggerReply started = ack(trigger, true, "started", null);
                starts.put(key, started);
                // Launching on its own thread lets the HTTP/control acknowledgement leave before
                // load starts.
                phaseTask = CompletableFuture.runAsync(() -> runPhase(workload), PHASES);
                return started;
            } finally {
                unlockAllShards();
            }
        }
    }

    private PerfTriggerReply ack(
            PerfTriggerRequest trigger, boolean accepted, String state, String reason) {
        return new PerfTriggerReply(
                trigger.runId(),
                trigger.cellId(),
                trigger.resetSeq(),
                trigger.phase(),
                accepted,
                state,
                config.configHash(),
                reason);
    }

    private void runPhase(Supplier<CompletionStage<Void>> workload) {
        PhaseWindow window = current;
        CompletionStage<Void> operations;
        try {
            operations =
                    workload == null ? CompletableFuture.completedFuture(null) : workload.get();
        } catch (Throwable error) {
            recordDiagnostic(error);
            operations = CompletableFuture.completedFuture(null);
        }
        Supplier<Object> stateSampler = samplePublicState;
        Object initialPublicState = stateSampler == null ? null : stateSampler.get();
        if (initialPublicState != null) {
            synchronized (gate) {
                publicStateSamples.add(initialPublicState);
            }
        }
        while (true) {
            long remaining = window.end() - PerfClock.now();
            if (remaining <= 0) {
                break;
            }
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(100_000_000L, remaining));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
            // Public runtime status may marshal to a runtime lane; never call it under the counter
            // lock.
            Object publicState = stateSampler == null ? null : stateSampler.get();
            synchronized (gate) {
                sampler.sample();
                if (publicState != null) {
                    publicStateSamples.add(publicState);
                }
            }
        }
        sampler.end();
        boolean interrupted = Thread.interrupted();
        if ("warmup".equals(window.phase())) {
            try {
                operations.toCompletableFuture().get();
            } catch (ExecutionException error) {
                recordDiagnostic(error.getCause() == null ? error : error.getCause());
            } catch (InterruptedException waitInterrupted) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException error) {
                recordDiagnostic(error);
            }
            operationsDrained().join();
        }
        synchronized (gate) {
            lockAllShards();
            try {
                endUnix = PerfClock.unixMs();
                current =
                        new PhaseWindow(
                                "complete", window.resetSeq(), window.start(), window.end(), true);
            } finally {
                unlockAllShards();
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public ResetReply reset(ResetRequest request, LongSupplier resetCapacity) {
        long requested = DecimalText.u64(request.resetSeq());
        synchronized (gate) {
            lockAllShards();
            try {
                PhaseWindow window = current;
                String resetSeq = window.resetSeq();
                boolean drained =
                        phaseTask.isDone()
                                && (window.start() == 0 || PerfClock.now() >= window.end())
                                && isDrained();
                if (config.runId().equals(request.runId())
                        && config.cellId().equals(request.cellId())
                        && resetAck != null
                        && resetAck.resetSeq().equals(request.resetSeq())
                        && drained) {
                    return resetAck;
                }
                boolean hasErrors;
                synchronized (errorGate) {
                    hasErrors = !byKind.isEmpty() || !harness.isEmpty() || !language.isEmpty();
                }
                String reason =
                        !config.runId().equals(request.runId())
                                        || !config.cellId().equals(request.cellId())
                                ? "Different run or cell."
                                : requested == 0
                                                || Long.compareUnsigned(
                                                                requested, DecimalText.u64(resetSeq))
                                                        <= 0
                                        ? "resetSeq must advance."
                                        : !drained || "setup".equals(window.phase())
                                                ? "Warmup or measured operations have not drained."
                                                : hasErrors ? "Previous phase failed." : null;
                if (reason != null) {
                    return new ResetReply(
                            false,
                            request.runId(),
                            request.cellId(),
                            config.role(),
                            config.roleInstance(),
                            request.resetSeq(),
                            PerfClock.unixMs(),
                            null,
                            reason,
                            Map.of());
                }
                synchronized (errorGate) {
                    errorCounts.clear();
                    byKind.clear();
                    harness.clear();
                    language.clear();
                    errors.clear();
                }
                for (ThreadCounters shard : shards) {
                    shard.clear();
                }
                publicStateSamples.clear();
                maxInflight.set(0);
                startUnix = null;
                endUnix = null;
                Runnable scenarioReset = onReset;
                if (scenarioReset != null) {
                    scenarioReset.run();
                }
                current = new PhaseWindow("reset", request.resetSeq(), 0, 0, false);
                String resetAt = PerfClock.unixMs();
                Long epoch = resetCapacity == null ? null : resetCapacity.getAsLong();
                Map<String, NullReason> reasons = new LinkedHashMap<>();
                if (epoch == null) {
                    reasons.put(
                            "/capacityEpoch",
                            new NullReason("NOT_APPLICABLE", "The client owns no Framework host."));
                }
                resetAck =
                        new ResetReply(
                                true,
                                config.runId(),
                                config.cellId(),
                                config.role(),
                                config.roleInstance(),
                                request.resetSeq(),
                                resetAt,
                                epoch == null ? null : DecimalText.of(epoch),
                                null,
                                reasons);
                return resetAck;
            } finally {
                unlockAllShards();
            }
        }
    }

    /**
     * Starts one measured logical operation using a caller-supplied start tick; returns that tick,
     * or -1 when the window is closed.
     */
    public long beginOperation(String direction, long started) {
        int index = directionIndex(direction);
        ThreadCounters shard = currentShard();
        shard.lock.lock();
        try {
            PhaseWindow window = current;
            if (window.sealed() || !window.contains(started)) {
                return -1;
            }
            // Each started op contributes (end - started) until a terminal shortens it by
            // (end - terminal).
            shard.addInflightArea(window.end() - started);
            shard.sent++;
            shard.directional[index]++;
            long pending = inflight.incrementAndGet();
            updateMaxInflight(pending);
            return started;
        } finally {
            shard.lock.unlock();
        }
    }

    /**
     * Starts one measured logical operation; returns its start ticks, or -1 when the window is
     * closed.
     */
    public long beginOperation(String direction) {
        return beginOperation(direction, PerfClock.now());
    }

    public long beginOperation() {
        return beginOperation("request");
    }

    public boolean completeOperation(long started) {
        return completeOperation(started, null, PerfClock.now());
    }

    public boolean completeOperation(long started, Throwable error) {
        return completeOperation(started, error, PerfClock.now());
    }

    /** Counts a terminal before sealing and before the measured window ends. */
    public boolean completeOperation(long started, Throwable error, Long completedTicks) {
        return completeOperation(
                started, error, completedTicks == null ? PerfClock.now() : completedTicks);
    }

    /** Counts a terminal using a caller-supplied tick without boxing or re-reading the clock. */
    public boolean completeOperation(long started, Throwable error, long terminal) {
        boolean notify = false;
        boolean counted = false;
        ThreadCounters shard = currentShard();
        shard.lock.lock();
        try {
            PhaseWindow window = current;
            long remaining = inflight.decrementAndGet();
            if (remaining == 0 && activeHandlers.get() == 0 && drainWaiterPresent) {
                notify = true;
            }
            if (!window.sealed() && terminal < window.end()) {
                shard.addInflightArea(-(window.end() - terminal));
                if (error != null) {
                    synchronized (errorGate) {
                        recordError(error, true);
                    }
                } else {
                    shard.completed++;
                    shard.latency.record(terminal - started);
                    counted = true;
                }
            }
        } finally {
            shard.lock.unlock();
        }
        if (notify) {
            notifyDrained();
        }
        return counted;
    }

    public void handlerEnter() {
        ThreadCounters shard = currentShard();
        shard.lock.lock();
        try {
            activeHandlers.incrementAndGet();
        } finally {
            shard.lock.unlock();
        }
    }

    public void handlerExit() {
        boolean notify = false;
        ThreadCounters shard = currentShard();
        shard.lock.lock();
        try {
            long remaining = activeHandlers.decrementAndGet();
            if (remaining == 0 && inflight.get() == 0 && drainWaiterPresent) {
                notify = true;
            }
        } finally {
            shard.lock.unlock();
        }
        if (notify) {
            notifyDrained();
        }
    }

    public void recordReply(PerfEchoRequest request) {
        recordApplicationCall(request, "reply", PerfClock.now());
    }

    public void recordReply(PerfEchoRequest request, long receivedTicks) {
        recordApplicationCall(request, "reply", receivedTicks);
    }

    /**
     * A public call this process starts (send) or a typed reply it returns, counted once inside its
     * own window.
     */
    public void recordApplicationCall(PerfEchoRequest request, String direction) {
        recordApplicationCall(request, direction, PerfClock.now());
    }

    public void recordApplicationCall(
            PerfEchoRequest request, String direction, long observedTicks) {
        int index = directionIndex(direction);
        ThreadCounters shard = currentShard();
        shard.lock.lock();
        try {
            PhaseWindow window = current;
            if (request.resetSeq().equals(window.resetSeq())
                    && window.contains(observedTicks)
                    && request.phase()
                            .equals("0".equals(window.resetSeq()) ? "warmup" : "measured")) {
                shard.directional[index]++;
            }
        } finally {
            shard.lock.unlock();
        }
    }

    public void recordDiagnostic(Throwable error) {
        synchronized (errorGate) {
            recordError(error, false);
        }
    }

    /** The public exception behind a completion stage's wrapper. */
    public static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String kindName(ZLinkFrameworkErrorKind kind) {
        StringBuilder name = new StringBuilder();
        for (String part : kind.name().split("_")) {
            name.append(part.charAt(0))
                    .append(part.substring(1).toLowerCase(java.util.Locale.ROOT));
        }
        return name.toString();
    }

    private void recordError(Throwable raw, boolean outcome) {
        Throwable error = unwrap(raw);
        String category = "failed";
        String publicKind = null;
        String harnessKind = null;
        String connectorCode = null;
        if (error instanceof ZLinkFrameworkException framework) {
            // The public enum exactly matches the common error kind names (§14.2).
            publicKind = kindName(framework.kind());
            increment(byKind, publicKind);
            if (framework.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED) {
                category = "timeout";
            }
        } else if (error instanceof PerfValidationException validation) {
            harnessKind = validation.kind();
            increment(harness, harnessKind);
            if ("CorrelationExpired".equals(harnessKind)) {
                category = "timeout"; // §13: an expired correlation is a timeout
            }
        } else if (error instanceof ZLinkStreamException connector) {
            connectorCode = connector.errorCode().name();
            increment(language, connector.getClass().getName());
            if (connector.errorCode() == ZLinkStreamErrorCode.REQUEST_TIMEOUT) {
                category = "timeout";
            }
        } else {
            increment(language, error.getClass().getName());
            if (error instanceof CancellationException) {
                category = "cancelled";
            } else if (error instanceof TimeoutException) {
                category = "timeout";
            }
        }
        if (outcome) {
            increment(errorCounts, category);
        }
        if (errors.size() < 32) {
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("type", error.getClass().getName());
            evidence.put("message", error.getMessage());
            evidence.put("publicKind", publicKind);
            evidence.put("harnessKind", harnessKind);
            evidence.put("connectorCode", connectorCode);
            errors.add(evidence);
        }
    }

    private static void increment(Map<String, Long> values, String key) {
        values.merge(key, 1L, (a, b) -> Math.addExact(a, b));
    }

    private static Map<String, Object> texts(Map<String, Long> values) {
        Map<String, Object> result = new LinkedHashMap<>();
        values.forEach((key, value) -> result.put(key, DecimalText.of(value)));
        return result;
    }

    private static long get(Map<String, Long> values, String key) {
        return values.getOrDefault(key, 0L);
    }

    public PerfSnapshot snapshot(Object publicStatus) {
        synchronized (gate) {
            PhaseWindow windowCopy;
            long sent = 0;
            long completed = 0;
            BigInteger inflightArea = BigInteger.ZERO;
            long[] directional = new long[DIRECTIONS.length];
            Histogram latency = new Histogram();
            Map<String, Long> errorCountsCopy;
            Map<String, Long> byKindCopy;
            Map<String, Long> harnessCopy;
            Map<String, Long> languageCopy;
            List<Object> errorsCopy;
            long peakInflight;
            long inflightNow;
            long activeHandlersNow;
            lockAllShards();
            try {
                windowCopy = current;
                for (ThreadCounters shard : shards) {
                    sent = Math.addExact(sent, shard.sent);
                    completed = Math.addExact(completed, shard.completed);
                    inflightArea = inflightArea.add(shard.inflightAreaValue());
                    for (int i = 0; i < directional.length; i++) {
                        directional[i] = Math.addExact(directional[i], shard.directional[i]);
                    }
                    latency.merge(shard.latency);
                }
                peakInflight = maxInflight.get();
                inflightNow = inflight.get();
                activeHandlersNow = activeHandlers.get();
                synchronized (errorGate) {
                    errorCountsCopy = new HashMap<>(errorCounts);
                    byKindCopy = new LinkedHashMap<>(byKind);
                    harnessCopy = new LinkedHashMap<>(harness);
                    languageCopy = new LinkedHashMap<>(language);
                    errorsCopy = List.copyOf(errors);
                }
            } finally {
                unlockAllShards();
            }
            long start = windowCopy.start();
            long end = windowCopy.end();
            String phase = windowCopy.phase();
            String resetSeq = windowCopy.resetSeq();
            long failed = get(errorCountsCopy, "failed");
            long timeout = get(errorCountsCopy, "timeout");
            long cancelled = get(errorCountsCopy, "cancelled");
            long inflightAtEnd = sent - (completed + failed + timeout + cancelled);
            Map<String, Object> metrics = new LinkedHashMap<>();
            Map<String, Object> histograms = new LinkedHashMap<>();
            Map<String, Object> runtime = new LinkedHashMap<>();
            Map<String, NullReason> reasons = new LinkedHashMap<>();
            MetricCatalog.baselineNulls(metrics, histograms, reasons);
            for (String key : MetricCatalog.OUTCOMES) {
                if (primary) {
                    long value =
                            switch (key) {
                                case "sent" -> sent;
                                case "completed" -> completed;
                                case "inflightAtEnd" -> inflightAtEnd;
                                default -> get(errorCountsCopy, key);
                            };
                    metrics.put("messages." + key, DecimalText.of(value));
                } else {
                    MetricCatalog.nullValue(
                            metrics,
                            reasons,
                            "metrics",
                            "messages." + key,
                            "NOT_APPLICABLE",
                            "Echo outcomes belong to the source process.");
                }
            }
            if (primary) {
                latency.export("latencyMs", "latency", metrics, histograms, reasons);
            } else {
                for (String suffix : MetricCatalog.LATENCY_SUFFIXES) {
                    MetricCatalog.nullValue(
                            metrics,
                            reasons,
                            "metrics",
                            "latency." + suffix,
                            "NOT_APPLICABLE",
                            "RTT belongs to the source process.");
                }
                for (String key : List.of("latencyMs")) {
                    MetricCatalog.nullValue(
                            histograms,
                            reasons,
                            "histograms",
                            key,
                            "NOT_APPLICABLE",
                            "RTT belongs to the source process.");
                }
            }
            RoleConfig.Workload workload = config.workload();
            boolean csClient = "client".equals(config.role()) && workload.connections() != null;
            for (String key : List.of("requested", "connected", "failed")) {
                if (csClient) {
                    long value =
                            switch (key) {
                                case "requested" -> connectionRange().count();
                                case "connected" -> connected;
                                default -> connectionFailures;
                            };
                    metrics.put("connections." + key, DecimalText.of(value));
                } else {
                    MetricCatalog.nullValue(
                            metrics,
                            reasons,
                            "metrics",
                            "connections." + key,
                            "NOT_APPLICABLE",
                            "This process owns no physical connector pool.");
                }
            }
            for (String key : List.of("logicalStreams", "inflight.max")) {
                if (primary && (!"logicalStreams".equals(key) || !csClient)) {
                    long value =
                            switch (key) {
                                case "logicalStreams" -> workload.logicalStreams();
                                default -> peakInflight;
                            };
                    metrics.put("load." + key, DecimalText.of(value));
                } else {
                    MetricCatalog.nullValue(
                            metrics,
                            reasons,
                            "metrics",
                            "load." + key,
                            "NOT_APPLICABLE",
                            "No server logical streams are owned here; CS slots are connector"
                                    + " based.");
                }
            }
            if (primary && end > start) {
                long until = Math.max(start, Math.min(PerfClock.now(), end));
                BigInteger area =
                        inflightArea.subtract(
                                BigInteger.valueOf(inflightNow)
                                        .multiply(BigInteger.valueOf(end - until)));
                metrics.put("load.inflight.mean", area.doubleValue() / (end - start));
            } else {
                MetricCatalog.nullValue(
                        metrics,
                        reasons,
                        "metrics",
                        "load.inflight.mean",
                        primary ? "PHASE_NOT_STARTED" : "NOT_APPLICABLE",
                        primary
                                ? "No positive measurement window is available."
                                : "This process has no applicable source load observation.");
            }
            long applicationCount = 0;
            for (int i = 0; i < DIRECTIONS.length; i++) {
                String direction = DIRECTIONS[i];
                long count = directional[i];
                applicationCount = Math.addExact(applicationCount, count);
                metrics.put("applicationMessages." + direction, DecimalText.of(count));
                metrics.put(
                        "applicationPayloadBytes." + direction,
                        DecimalText.of(Math.multiplyExact(count, (long) workload.payloadSize())));
            }
            Double seconds = start == 0 ? null : (end - start) / 1e9;
            metrics.put(
                    "throughput.kops",
                    primary && seconds != null && seconds > 0
                            ? completed / seconds / 1000
                            : null);
            metrics.put(
                    "throughput.messagesPerSec",
                    seconds != null && seconds > 0 ? applicationCount / seconds : null);
            metrics.put(
                    "throughput.megabytesPerSec",
                    seconds != null && seconds > 0
                            ? applicationCount * (double) workload.payloadSize() / seconds / 1048576
                            : null);
            metrics.put("errors.byKind", texts(byKindCopy));
            metrics.put("errors.harness", texts(harnessCopy));
            metrics.put("errors.language", texts(languageCopy));
            for (String key :
                    List.of(
                            "throughput.kops",
                            "throughput.messagesPerSec",
                            "throughput.megabytesPerSec")) {
                if (metrics.get(key) == null) {
                    reasons.put(
                            "/metrics/" + key,
                            new NullReason(
                                    start == 0 ? "PHASE_NOT_STARTED" : "NOT_APPLICABLE",
                                    "No applicable completed measurement window."));
                }
            }
            if ("complete".equals(phase)) {
                sampler.export(metrics, runtime, reasons);
            } else {
                for (String key :
                        List.of(
                                "process.cpuPercent",
                                "process.rssMb",
                                "process.allocatedMb",
                                "gc.gen0",
                                "gc.gen1",
                                "gc.gen2")) {
                    MetricCatalog.nullValue(
                            metrics,
                            reasons,
                            "metrics",
                            key,
                            "PHASE_NOT_STARTED",
                            "Process window sampling has not completed.");
                }
            }
            runtime.put(
                    "setupEvidence",
                    ProcessSampler.named("setupEvidence", "observation", "array", setupEvidence));
            runtime.put(
                    "publicReadinessSamples",
                    ProcessSampler.named(
                            "public host readiness and pressure samples",
                            "observation",
                            "array",
                            List.copyOf(publicStateSamples)));
            runtime.put(
                    "errors",
                    ProcessSampler.named("firstErrors", "observation", "array", errorsCopy));
            runtime.put(
                    "activeHandlers",
                    ProcessSampler.named(
                            "application active handlers",
                            "count",
                            "integer",
                            DecimalText.of(activeHandlersNow)));
            Map<String, Object> window = new LinkedHashMap<>();
            window.put("startedAtUnixMs", startUnix);
            window.put("endedAtUnixMs", endUnix);
            window.put("startTicks", start == 0 ? null : DecimalText.of(start));
            window.put("endTicks", end == 0 ? null : DecimalText.of(end));
            window.put("measuredSeconds", seconds);
            window.forEach(
                    (key, value) -> {
                        if (value == null) {
                            reasons.put(
                                    "/window/" + key,
                                    new NullReason(
                                            "PHASE_NOT_STARTED",
                                            "Measurement window has not completed."));
                        }
                    });
            for (String key :
                    List.of(
                            "alignmentMethod",
                            "maxErrorNs",
                            "validFromTicks",
                            "validThroughTicks")) {
                reasons.put(
                        "/clock/" + key,
                        new NullReason(
                                "NOT_APPLICABLE", "RTT uses the caller process clock only."));
            }
            if (publicStatus == null) {
                reasons.put(
                        "/publicStatus",
                        new NullReason(
                                "NOT_APPLICABLE", "The client has no Framework host runtime."));
            }
            List<Map<String, Object>> serialized = new ArrayList<>();
            int index = 0;
            for (String[] type : messageTypes) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("direction", type[0]);
                row.put("packetName", type[1]);
                row.put("logicalPayloadBytes", DecimalText.of(workload.payloadSize()));
                row.put("observedSerializedBytes", null);
                serialized.add(row);
                reasons.put(
                        "/serializedMessageBytes/" + index + "/observedSerializedBytes",
                        new NullReason(
                                "PUBLIC_OBSERVATION_UNSUPPORTED",
                                "No public per-DTO serialized byte observation; the measured"
                                        + " message is serialized once by the Framework."));
                index++;
            }
            Map<String, Object> provenance = new LinkedHashMap<>(config.provenance());
            provenance.put("pid", ProcessHandle.current().pid());
            provenance.put("host", hostName());
            provenance.put("messageCountScope", "application-call-boundaries");
            provenance.put("configHash", config.configHash());
            provenance.put("resetAcknowledgement", resetAck);
            provenance.put("primaryEchoOwner", primary);
            provenance.put("runtimeVersion", System.getProperty("java.version"));
            provenance.put("effectiveProcessorCount", Runtime.getRuntime().availableProcessors());
            Map<String, Object> executor = new LinkedHashMap<>();
            executor.put("name", "JVM");
            executor.put("vm", ManagementFactory.getRuntimeMXBean().getVmName());
            executor.put("availableProcessors", Runtime.getRuntime().availableProcessors());
            executor.put("commonPoolParallelism", ForkJoinPool.commonPool().getParallelism());
            executor.put("maxHeapBytes", DecimalText.of(Runtime.getRuntime().maxMemory()));
            executor.put("liveThreadCount", ManagementFactory.getThreadMXBean().getThreadCount());
            executor.put(
                    "inputArguments", ManagementFactory.getRuntimeMXBean().getInputArguments());
            provenance.put("executor", executor);
            PerfSnapshot snapshot =
                    new PerfSnapshot(
                            config.runId(),
                            config.cellId(),
                            resetSeq,
                            config.language(),
                            config.role(),
                            config.roleInstance(),
                            config.configHash(),
                            phase,
                            window,
                            PerfClock.metadata(),
                            serialized,
                            metrics,
                            histograms,
                            reasons,
                            publicStatus,
                            runtime,
                            provenance);
            Consumer<PerfSnapshot> enrich = enrichSnapshot;
            if (enrich != null) {
                enrich.accept(snapshot);
            }
            return snapshot;
        }
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException error) {
            return "unknown";
        }
    }
}
