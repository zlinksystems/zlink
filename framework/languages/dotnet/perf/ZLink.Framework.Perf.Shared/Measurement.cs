using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Errors;

namespace ZLink.Framework.Perf;

// Application cohort accounting only. No socket state, retry, transport polling or completion pump.
public sealed class Measurement : IDisposable
{
    private readonly RoleConfig config;
    private readonly bool primary;
    private readonly Func<long>? clock;
    private readonly object gate = new();
    private readonly object errorGate = new();
    private readonly ProcessSampler sampler = new();
    private readonly List<ThreadCounters> shards = [];
    private readonly ThreadLocal<ThreadCounters> localCounters;
    private readonly Dictionary<string, ulong> errorOutcomes = [];
    private readonly Dictionary<string, ulong> byKind = [],
        harness = [], language = [];
    private readonly List<object> errors = [];
    private readonly List<object> publicStateSamples = [];
    private long inflight, maxInflight, liveWork;
    private int firstSendProbeRecorded;
    private TaskCompletionSource? drainWaiter;
    private PhaseWindow current = new("setup", "0", 0, 0, false);
    private string? startUnix, endUnix;
    private ResetReply? resetAck;
    private readonly Dictionary<string, PerfTriggerReply> starts = [];
    private Task phaseTask = Task.CompletedTask;

    public Measurement(RoleConfig config, bool primary, Func<long>? clock = null)
    {
        this.config = config;
        this.primary = primary;
        this.clock = clock;
        Pattern = new(config.workload.payloadSize);
        localCounters = new(() =>
        {
            lock (gate)
            {
                var shard = new ThreadCounters();
                shards.Add(shard);
                return shard;
            }
        });
    }

    private sealed record PhaseWindow(string Phase, string ResetSeq, long Start, long End, bool Sealed);

    private const int DirectionCount = 4;
    private static readonly string[] DirectionNames = ["request", "send", "reply", "event"];

    private static int DirectionIndex(string direction) =>
        direction switch
        {
            "request" => 0,
            "send" => 1,
            "reply" => 2,
            "event" => 3,
            _ => throw new ArgumentOutOfRangeException(nameof(direction), direction, null),
        };

    private sealed class ThreadCounters
    {
        public ulong Sent;
        public ulong Completed;
        public long InflightArea;
        public Histogram? Latency;
        public readonly ulong[] Directional = new ulong[DirectionCount];

        public void Clear()
        {
            Sent = 0;
            Completed = 0;
            InflightArea = 0;
            Latency = null;
            Array.Clear(Directional);
        }
    }

    // With gate held, take all shard locks in registration order. A writer takes one
    // shard and never takes gate while holding it.
    private readonly struct CounterBarrier : IDisposable
    {
        private readonly List<ThreadCounters> shards;
        private readonly int count;

        public CounterBarrier(List<ThreadCounters> shards)
        {
            this.shards = shards;
            count = shards.Count;
            for (var i = 0; i < count; i++)
                Monitor.Enter(shards[i]);
        }

        public void Dispose()
        {
            for (var i = count - 1; i >= 0; i--)
                Monitor.Exit(shards[i]);
        }
    }

    public RoleConfig Config => config;
    public PayloadPattern Pattern { get; }
    public string Phase => Volatile.Read(ref current).Phase;
    public string ResetSeq => Volatile.Read(ref current).ResetSeq;
    public long EndTicks => Volatile.Read(ref current).End;
    public long StartTicks => Volatile.Read(ref current).Start;
    public long Now => clock is null ? PerfClock.Now : clock();
    public Task PhaseTask
    {
        get
        {
            lock (gate)
                return phaseTask;
        }
    }

    public long CallDeadlineTicks() => CallDeadlineTicks(Now);

    private long CallDeadlineTicks(long nowTicks)
    {
        var window = Volatile.Read(ref current);
        return window.Start == 0
            ? checked(
                nowTicks
                + (long)config.workload.setupTimeoutMs * PerfClock.NanosecondsPerMillisecond
            )
            : checked(
                window.End + (long)config.workload.drainTimeoutMs * PerfClock.NanosecondsPerMillisecond
            );
    }

    private static TimeSpan RemainingTimeout(long deadlineTicks, long fromTicks, int extraMs = 0)
    {
        var remaining = Math.Max(1L, deadlineTicks - fromTicks);
        var milliseconds = Math.DivRem(
            remaining,
            PerfClock.NanosecondsPerMillisecond,
            out var remainder
        );
        if (remainder != 0)
            milliseconds++;
        if (extraMs != 0)
            milliseconds += extraMs;
        return TimeSpan.FromMilliseconds(milliseconds);
    }

    public TimeSpan CallTimeout(bool driver = false)
    {
        var now = Now;
        return RemainingTimeout(
            CallDeadlineTicks(now),
            now,
            driver ? config.workload.drainTimeoutMs : 0
        );
    }

    public TimeSpan CallTimeoutFrom(long issuedTicks) =>
        RemainingTimeout(CallDeadlineTicks(issuedTicks), issuedTicks);

    private bool IsDrained() => liveWork == 0;

    public Task WaitForOperationsAsync()
    {
        lock (gate)
        {
            using var barrier = new CounterBarrier(shards);
            return IsDrained()
                ? Task.CompletedTask
                : GetDrainWaiter().Task;
        }
    }

    private TaskCompletionSource GetDrainWaiter()
    {
        if (drainWaiter is null)
            Volatile.Write(ref drainWaiter, new(TaskCreationOptions.RunContinuationsAsynchronously));
        return drainWaiter;
    }

    private void FinishWork()
    {
        // The shard stays locked through the zero transition and notification. A new
        // waiter can only be installed after every current writer has left its shard.
        if (Interlocked.Decrement(ref liveWork) == 0 && Volatile.Read(ref drainWaiter) is not null)
            Interlocked.Exchange(ref drainWaiter, null)?.SetResult();
    }

    public bool CanIssue
    {
        get
        {
            var window = Volatile.Read(ref current);
            return !window.Sealed && window.Start != 0 && Now < window.End;
        }
    }
    public bool HasErrors
    {
        get
        {
            lock (errorGate)
                return byKind.Count + harness.Count + language.Count != 0;
        }
    }
    public object[] ErrorEvidence
    {
        get
        {
            lock (errorGate)
                return errors.ToArray();
        }
    }
    public ulong Connected { get; set; }
    public ulong ConnectionFailures { get; set; }
    public object[] SetupEvidence { get; set; } = [];
    public void RecordFirstSendProbe(string correlationId)
    {
        if (Volatile.Read(ref firstSendProbeRecorded) != 0 ||
            Interlocked.CompareExchange(ref firstSendProbeRecorded, 1, 0) != 0)
            return;
        SetupEvidence = [new { kind = "typedProbeSend", source = "IZLinkSendHandler<PerfEchoRequest>", observedValue = correlationId }];
    }
    public string? CoreVersion { get; set; }
    public Func<object>? SamplePublicState { get; set; }

    // A scenario's own counters: cleared with the window at reset, and added to every snapshot (family metrics, §14).
    public Action? OnReset { get; set; }
    public Action<PerfMetricsSnapshot>? EnrichSnapshot { get; set; }

    // True only while the runner reads the final snapshot of a phase.
    public bool FinalSnapshot { get; set; }

    // The typed messages this scenario's measured path carries, one serializedMessageBytes row each (§15.2).
    public (string direction, string packetName)[] MessageTypes { get; set; } =
    [("request", nameof(PerfEchoRequest)), ("reply", nameof(PerfEchoReply))];

    public PerfEchoRequest Request(int stream, ulong sequence, bool probe = false)
    {
        var window = Volatile.Read(ref current);
        var requestPhase = probe || window.Phase == "warmup" ? "warmup" : "measured";
        return new()
        {
            runId = config.runId,
            cellId = config.cellId,
            resetSeq = probe ? "0" : window.ResetSeq,
            phase = requestPhase,
            clientId = stream,
            sequence = DecimalText.Of(sequence),
            correlationId = $"{config.cellId}/{requestPhase}/{stream}/{sequence}",
            sentTicks = DecimalText.Of(Now),
            clockDomainId = PerfClock.Domain,
            returnSpotId = null,
            returnChannel = null,
            payload = Pattern.Base64,
        };
    }

    // A send/send request names its return address (§10.4, §10.6); an echo request names none.
    public void ValidateRequest(
        PerfEchoRequest request,
        string? returnChannel = null,
        string? returnSpotId = null
    )
    {
        if (
            request.runId != config.runId
            || request.cellId != config.cellId
            || request.clientId < 0
            || request.phase is not ("warmup" or "measured")
            || request.returnSpotId != returnSpotId
            || request.returnChannel != returnChannel
            || request.correlationId
                != $"{request.cellId}/{request.phase}/{request.clientId}/{request.sequence}"
            || string.IsNullOrEmpty(request.clockDomainId)
        )
            throw new PerfValidationException(
                "IdentityMismatch",
                "Request identity does not match the cell."
            );
        DecimalText.U64(request.sequence);
        DecimalText.I64(request.sentTicks);
        var seq = DecimalText.U64(request.resetSeq);
        if (request.phase == "warmup" ? seq != 0 : seq == 0 || request.resetSeq != ResetSeq)
            throw new PerfValidationException(
                "PhaseMismatch",
                "Request reset sequence does not match the phase."
            );
        Pattern.Validate(request.payload);
    }

    public PerfTriggerReply Start(PerfTriggerRequest trigger, Func<Task>? workload)
    {
        lock (gate)
        {
            var resetSeq = current.ResetSeq;
            if (
                trigger.runId != config.runId
                || trigger.cellId != config.cellId
                || trigger.phase is not ("warmup" or "measured")
                || trigger.resetSeq != resetSeq
                || (trigger.phase == "warmup" ? resetSeq != "0" : resetSeq == "0")
            )
                return Ack(trigger, false, "rejected", "Identity, resetSeq or phase is invalid.");
            var key = trigger.phase + "/" + trigger.resetSeq;
            if (starts.TryGetValue(key, out var previous))
                return previous with { state = "alreadyStarted" };
            using var barrier = new CounterBarrier(shards);
            if (
                !phaseTask.IsCompleted
                || !IsDrained()
                || (trigger.phase == "warmup" ? current.Phase != "setup" : current.Phase != "reset")
            )
                return Ack(trigger, false, "rejected", "Previous phase has not drained and reset.");
            var start = Now;
            var seconds = trigger.phase == "warmup"
                ? config.workload.warmupSeconds
                : config.workload.durationSeconds;
            var end = checked(start + (long)(seconds * 1e9));
            Volatile.Write(ref current, new(trigger.phase, resetSeq, start, end, false));
            startUnix = PerfClock.UnixMs;
            sampler.Start();
            var ack = Ack(trigger, true, "started", null);
            starts.Add(key, ack);
            // Launching on the pool lets the HTTP/control acknowledgement leave before load consumes threads.
            phaseTask = Task.Run(() => RunPhase(workload));
            return ack;
        }
    }

    private PerfTriggerReply Ack(
        PerfTriggerRequest trigger,
        bool accepted,
        string state,
        string? reason
    ) =>
        new()
        {
            runId = trigger.runId,
            cellId = trigger.cellId,
            resetSeq = trigger.resetSeq,
            phase = trigger.phase,
            accepted = accepted,
            state = state,
            reason = reason,
            configHash = config.configHash,
        };

    private async Task RunPhase(Func<Task>? workload)
    {
        var window = Volatile.Read(ref current);
        Task operations;
        try
        {
            operations = workload?.Invoke() ?? Task.CompletedTask;
        }
        catch (Exception error)
        {
            RecordDiagnostic(error);
            operations = Task.CompletedTask;
        }
        var observedOperations = operations.ContinueWith(
            completed =>
            {
                if (completed.IsFaulted)
                    RecordDiagnostic(completed.Exception!.GetBaseException());
                else if (completed.IsCanceled)
                    RecordDiagnostic(new OperationCanceledException());
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        var initialPublicState = SamplePublicState?.Invoke();
        if (initialPublicState is not null)
            lock (gate)
                publicStateSamples.Add(initialPublicState);
        while (true)
        {
            var remaining = window.End - Now;
            if (remaining <= 0)
                break;
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(100, remaining / 1e6)))
                .ConfigureAwait(false);
            // Public runtime status may marshal to a runtime lane; never call it under the counter lock.
            var publicState = SamplePublicState?.Invoke();
            lock (gate)
            {
                sampler.Sample();
                if (publicState is not null)
                    publicStateSamples.Add(publicState);
            }
        }
        // Warmup must drain before reset; measured seals the window with unresolved work counted as inflight.
        if (window.Phase == "warmup")
        {
            await observedOperations.ConfigureAwait(false);
            await WaitForOperationsAsync().ConfigureAwait(false);
        }
        lock (gate)
        {
            using var barrier = new CounterBarrier(shards);
            sampler.End();
            endUnix = PerfClock.UnixMs;
            Volatile.Write(ref current, window with { Phase = "complete", Sealed = true });
        }
    }

    public ResetReply Reset(ResetRequest request, Func<ulong>? resetCapacity)
    {
        var requested = DecimalText.U64(request.resetSeq);
        lock (gate)
        {
            using var barrier = new CounterBarrier(shards);
            var drained =
                phaseTask.IsCompleted
                && (current.Start == 0 || Now >= current.End)
                && IsDrained();
            if (
                request.runId == config.runId
                && request.cellId == config.cellId
                && resetAck?.resetSeq == request.resetSeq
                && drained
            )
                return resetAck;
            string? reason =
                request.runId != config.runId || request.cellId != config.cellId
                    ? "Different run or cell."
                : requested == 0 || requested <= DecimalText.U64(current.ResetSeq)
                    ? "resetSeq must advance."
                : !drained || current.Phase == "setup" ? "Warmup or measured operations have not drained."
                : HasErrors ? "Previous phase failed."
                : null;
            if (reason is not null)
                return new(
                    false,
                    request.runId,
                    request.cellId,
                    config.role,
                    config.roleInstance,
                    request.resetSeq,
                    PerfClock.UnixMs,
                    null,
                    reason,
                    []
                );
            lock (errorGate)
            {
                errorOutcomes.Clear();
                byKind.Clear();
                harness.Clear();
                language.Clear();
                errors.Clear();
            }
            foreach (var shard in shards)
                shard.Clear();
            publicStateSamples.Clear();
            maxInflight = 0;
            startUnix = endUnix = null;
            OnReset?.Invoke();
            Volatile.Write(ref current, new("reset", request.resetSeq, 0, 0, false));
            var resetAt = PerfClock.UnixMs;
            var epoch = resetCapacity?.Invoke();
            Dictionary<string, NullReason> reasons = [];
            if (epoch is null)
                reasons["/capacityEpoch"] = new(
                    "NOT_APPLICABLE",
                    "The client owns no Framework host."
                );
            return resetAck = new(
                true,
                config.runId,
                config.cellId,
                config.role,
                config.roleInstance,
                request.resetSeq,
                resetAt,
                epoch.HasValue ? DecimalText.Of(epoch.Value) : null,
                null,
                reasons
            );
        }
    }

    public bool BeginOperation(out long started, string direction = "request")
    {
        started = Now;
        return BeginOperation(started, direction);
    }

    public bool BeginOperation(long started, string direction = "request")
    {
        var directionIndex = DirectionIndex(direction);
        var shard = localCounters.Value!;
        lock (shard)
        {
            var window = Volatile.Read(ref current);
            if (window.Sealed || window.Start == 0 || started >= window.End)
                return false;
            shard.Sent = checked(shard.Sent + 1);
            Interlocked.Increment(ref liveWork);
            var pending = Interlocked.Increment(ref inflight);
            // A start contributes to the end of the window until a terminal shortens it.
            shard.InflightArea += window.End - started;
            var peak = Volatile.Read(ref maxInflight);
            while (pending > peak)
            {
                var previous = Interlocked.CompareExchange(ref maxInflight, pending, peak);
                if (previous == peak)
                    break;
                peak = previous;
            }
            shard.Directional[directionIndex] = checked(shard.Directional[directionIndex] + 1);
            return true;
        }
    }

    public bool CompleteOperation(
        long started,
        Exception? error = null,
        long? completedTicks = null
    )
    {
        var completed = completedTicks ?? Now;
        var shard = localCounters.Value!;
        lock (shard)
        {
            var window = Volatile.Read(ref current);
            if (window.Sealed)
                return false;
            Interlocked.Decrement(ref inflight);
            try
            {
                if (completed >= window.End)
                    return false;
                shard.InflightArea -= window.End - completed;
                if (error is null)
                {
                    shard.Completed = checked(shard.Completed + 1);
                    (shard.Latency ??= new()).Record(completed - started);
                    return true;
                }
                lock (errorGate)
                    RecordError(error, true);
                return false;
            }
            finally
            {
                FinishWork();
            }
        }
    }

    public void HandlerEnter()
    {
        var shard = localCounters.Value!;
        lock (shard)
            Interlocked.Increment(ref liveWork);
    }

    public void HandlerExit()
    {
        var shard = localCounters.Value!;
        lock (shard)
            FinishWork();
    }

    public void RecordReply(PerfEchoRequest request) =>
        RecordApplicationCall(request, "reply", Now);

    public void RecordReply(PerfEchoRequest request, long receivedTicks) =>
        RecordApplicationCall(request, "reply", receivedTicks);

    // A public call this process starts (send) or a typed reply it returns, counted once inside its own window.
    public void RecordApplicationCall(PerfEchoRequest request, string direction) =>
        RecordApplicationCall(request, direction, Now);

    public void RecordApplicationCall(
        PerfEchoRequest request,
        string direction,
        long observedTicks
    )
    {
        var directionIndex = DirectionIndex(direction);
        var shard = localCounters.Value!;
        lock (shard)
        {
            var window = Volatile.Read(ref current);
            if (
                request.resetSeq == window.ResetSeq
                && window.Start != 0
                && observedTicks < window.End
                && request.phase == (window.ResetSeq == "0" ? "warmup" : "measured")
            )
                shard.Directional[directionIndex] = checked(shard.Directional[directionIndex] + 1);
        }
    }

    public void RecordDiagnostic(Exception error)
    {
        lock (gate)
        {
            if (!current.Sealed)
                lock (errorGate)
                    RecordError(error, false);
        }
    }

    private void RecordError(Exception error, bool outcome)
    {
        var category = "failed";
        if (error is ZLinkFrameworkException framework)
        {
            // The public enum carries the Framework error kind.
            Increment(byKind, framework.Kind.ToString());
            if (framework.Kind == ZLinkFrameworkErrorKind.DeadlineExceeded)
                category = "timeout";
        }
        else if (error is PerfValidationException validation)
        {
            Increment(harness, validation.Kind);
            if (validation.Kind == "CorrelationExpired")
                category = "timeout"; // §13: an expired correlation is a timeout
        }
        else if (error is ZlinkStreamException connector)
        {
            Increment(language, connector.GetType().FullName!);
            if (connector.Error.Code == ZlinkStreamErrorCode.RequestTimeout)
                category = "timeout";
        }
        else
        {
            Increment(language, error.GetType().FullName ?? error.GetType().Name);
            if (error is OperationCanceledException)
                category = "cancelled";
            else if (error is TimeoutException)
                category = "timeout";
        }
        if (outcome)
            Increment(errorOutcomes, category);
        if (errors.Count < 32)
            errors.Add(
                new
                {
                    type = error.GetType().FullName,
                    error.Message,
                    publicKind = (error as ZLinkFrameworkException)?.Kind.ToString(),
                    harnessKind = (error as PerfValidationException)?.Kind,
                    connectorCode = (error as ZlinkStreamException)?.Error.Code.ToString(),
                }
            );
    }

    private static void Increment(Dictionary<string, ulong> values, string key) =>
        Add(values, key, 1);

    private static void Add(Dictionary<string, ulong> values, string key, ulong count) =>
        values[key] = checked(values.GetValueOrDefault(key) + count);

    public PerfMetricsSnapshot Snapshot(object? publicStatus)
    {
        lock (gate)
        {
            using var barrier = new CounterBarrier(shards);
            var (phase, resetSeq, start, end, _) = current;
            var latency = new Histogram();
            var counts = new Dictionary<string, ulong>(errorOutcomes);
            var directional = new ulong[DirectionCount];
            long inflightArea = 0;
            foreach (var shard in shards)
            {
                Add(counts, "sent", shard.Sent);
                Add(counts, "completed", shard.Completed);
                inflightArea += shard.InflightArea;
                if (shard.Latency is { } samples)
                    latency.Merge(samples);
                for (var i = 0; i < DirectionCount; i++)
                    directional[i] = checked(directional[i] + shard.Directional[i]);
            }
            Dictionary<string, object?> metrics = [],
                histograms = [],
                runtime = [];
            Dictionary<string, NullReason> reasons = [];
            MetricCatalog.BaselineNulls(metrics, histograms, reasons);
            var inflightAtEnd =
                counts.GetValueOrDefault("sent")
                - counts.GetValueOrDefault("completed")
                - counts.GetValueOrDefault("failed")
                - counts.GetValueOrDefault("timeout")
                - counts.GetValueOrDefault("cancelled");
            foreach (var key in MetricCatalog.Outcomes)
                if (key == "inflightAtEnd")
                    metrics["messages." + key] = DecimalText.Of(inflightAtEnd);
                else if (primary)
                    metrics["messages." + key] = DecimalText.Of(counts.GetValueOrDefault(key));
                else
                    MetricCatalog.Null(
                        metrics,
                        reasons,
                        "metrics",
                        "messages." + key,
                        "NOT_APPLICABLE",
                        "Echo outcomes belong to the source process."
                    );
            if (primary)
            {
                latency.Export("latencyMs", "latency", metrics, histograms, reasons);
            }
            else
            {
                foreach (var prefix in new[] { "latency" })
                foreach (var suffix in MetricCatalog.LatencySuffixes)
                    MetricCatalog.Null(
                        metrics,
                        reasons,
                        "metrics",
                        prefix + "." + suffix,
                        "NOT_APPLICABLE",
                        "RTT belongs to the source process."
                    );
                foreach (var key in new[] { "latencyMs" })
                    MetricCatalog.Null(
                        histograms,
                        reasons,
                        "histograms",
                        key,
                        "NOT_APPLICABLE",
                        "RTT belongs to the source process."
                    );
            }
            var csClient = config.role == "client" && config.workload.connections is not null;
            foreach (var key in new[] { "requested", "connected", "failed" })
                if (csClient)
                    metrics["connections." + key] = DecimalText.Of(
                        key switch
                        {
                            "requested" => (ulong)(
                                config.workload.connections!.Value / config.workload.clientCount
                                + (
                                    config.roleInstance
                                    < config.workload.connections.Value
                                        % config.workload.clientCount
                                        ? 1
                                        : 0
                                )
                            ),
                            "connected" => Connected,
                            _ => ConnectionFailures,
                        }
                    );
                else
                    MetricCatalog.Null(
                        metrics,
                        reasons,
                        "metrics",
                        "connections." + key,
                        "NOT_APPLICABLE",
                        "This process owns no physical connector pool."
                    );
            foreach (var key in new[] { "logicalStreams", "inflight.max" })
                if (primary && (key != "logicalStreams" || !csClient))
                    metrics["load." + key] = DecimalText.Of(
                        key switch
                        {
                            "logicalStreams" => (ulong)config.workload.logicalStreams!.Value,
                            _ => (ulong)maxInflight,
                        }
                    );
                else
                    MetricCatalog.Null(
                        metrics,
                        reasons,
                        "metrics",
                        "load." + key,
                        "NOT_APPLICABLE",
                        "No server logical streams are owned here; CS slots are connector based."
                    );
            var applicationCount = 0UL;
            for (var i = 0; i < DirectionNames.Length; i++)
            {
                var direction = DirectionNames[i];
                var count = directional[i];
                applicationCount = checked(applicationCount + count);
                metrics["applicationMessages." + direction] = DecimalText.Of(count);
                metrics["applicationPayloadBytes." + direction] = DecimalText.Of(
                    checked(count * (ulong)config.workload.payloadSize)
                );
            }
            var seconds = start == 0 ? (double?)null : (end - start) / 1e9;
            if (primary && end > start && Now >= end)
                metrics["load.inflight.mean"] = (double)inflightArea / (end - start);
            else
                MetricCatalog.Null(
                    metrics,
                    reasons,
                    "metrics",
                    "load.inflight.mean",
                    primary ? "PHASE_NOT_STARTED" : "NOT_APPLICABLE",
                    primary
                        ? "No completed measurement window is available."
                        : "This process has no applicable source load observation."
                );
            metrics["throughput.kops"] =
                primary && seconds > 0
                    ? counts.GetValueOrDefault("completed") / seconds.Value / 1000
                    : null;
            metrics["throughput.messagesPerSec"] =
                seconds > 0 ? applicationCount / seconds.Value : null;
            metrics["throughput.megabytesPerSec"] =
                seconds > 0
                    ? applicationCount
                        * (double)config.workload.payloadSize
                        / seconds.Value
                        / 1048576
                    : null;
            metrics["errors.byKind"] = byKind.ToDictionary(
                p => p.Key,
                p => DecimalText.Of(p.Value)
            );
            metrics["errors.harness"] = harness.ToDictionary(
                p => p.Key,
                p => DecimalText.Of(p.Value)
            );
            metrics["errors.language"] = language.ToDictionary(
                p => p.Key,
                p => DecimalText.Of(p.Value)
            );
            foreach (
                var key in new[]
                {
                    "throughput.kops",
                    "throughput.messagesPerSec",
                    "throughput.megabytesPerSec",
                }
            )
                if (metrics[key] is null)
                    reasons["/metrics/" + key] = new(
                        start == 0 ? "PHASE_NOT_STARTED" : "NOT_APPLICABLE",
                        "No applicable completed measurement window."
                    );
            if (phase == "complete")
                sampler.Export(metrics, runtime);
            else
                foreach (
                    var key in new[]
                    {
                        "process.cpuPercent",
                        "process.rssMb",
                        "process.allocatedMb",
                        "gc.gen0",
                        "gc.gen1",
                        "gc.gen2",
                    }
                )
                    MetricCatalog.Null(
                        metrics,
                        reasons,
                        "metrics",
                        key,
                        "PHASE_NOT_STARTED",
                        "Process window sampling has not completed."
                    );
            runtime["setupEvidence"] = new
            {
                name = "setupEvidence",
                unit = "observation",
                type = "array",
                value = SetupEvidence,
            };
            runtime["publicReadinessSamples"] = new
            {
                name = "public host readiness and pressure samples",
                unit = "observation",
                type = "array",
                value = publicStateSamples.ToArray(),
            };
            runtime["errors"] = new
            {
                name = "firstErrors",
                unit = "observation",
                type = "array",
                value = errors.ToArray(),
            };
            runtime["activeHandlers"] = new
            {
                name = "application active handlers",
                unit = "count",
                type = "integer",
                value = DecimalText.Of((ulong)(liveWork - inflight)),
            };
            var window = new Window(
                startUnix,
                endUnix,
                start == 0 ? null : DecimalText.Of(start),
                end == 0 ? null : DecimalText.Of(end),
                seconds
            );
            foreach (
                var property in new (string key, object? value)[]
                {
                    ("startedAtUnixMs", window.startedAtUnixMs),
                    ("endedAtUnixMs", window.endedAtUnixMs),
                    ("startTicks", window.startTicks),
                    ("endTicks", window.endTicks),
                    ("measuredSeconds", window.measuredSeconds),
                }
            )
                if (property.value is null)
                    reasons["/window/" + property.key] = new(
                        "PHASE_NOT_STARTED",
                        "Measurement window has not completed."
                    );
            foreach (
                var key in new[]
                {
                    "alignmentMethod",
                    "maxErrorNs",
                    "validFromTicks",
                    "validThroughTicks",
                }
            )
                reasons["/clock/" + key] = new(
                    "NOT_APPLICABLE",
                    "RTT uses the caller process clock only."
                );
            if (publicStatus is null)
                reasons["/publicStatus"] = new(
                    "NOT_APPLICABLE",
                    "The client has no Framework host runtime."
                );
            var serialized = MessageTypes
                .Select(type => new SerializedMessageBytes(
                    type.direction,
                    type.packetName,
                    DecimalText.Of((ulong)config.workload.payloadSize),
                    null
                ))
                .ToArray();
            for (var i = 0; i < serialized.Length; i++)
                reasons[$"/serializedMessageBytes/{i}/observedSerializedBytes"] = new(
                    "PUBLIC_OBSERVATION_UNSUPPORTED",
                    "No public per-DTO serialized byte observation; the measured message is serialized once by the Framework."
                );
            var provenance = new Dictionary<string, object?>(config.provenance)
            {
                ["pid"] = Environment.ProcessId,
                ["host"] = Environment.MachineName,
                ["messageCountScope"] = "application-call-boundaries",
                ["configHash"] = config.configHash,
                ["resetAcknowledgement"] = resetAck,
                ["primaryEchoOwner"] = primary,
                ["runtimeVersion"] = Environment.Version.ToString(),
                ["effectiveProcessorCount"] = Environment.ProcessorCount,
            };
            if (CoreVersion is not null)
                provenance["coreVersion"] = CoreVersion;
            provenance["gc"] = new
            {
                server = System.Runtime.GCSettings.IsServerGC,
                concurrent = GC.GetConfigurationVariables().GetValueOrDefault("ConcurrentGC"),
                latencyMode = System.Runtime.GCSettings.LatencyMode.ToString(),
            };
            ThreadPool.GetMaxThreads(out var maxWorkerThreads, out var maxCompletionThreads);
            ThreadPool.GetMinThreads(out var minWorkerThreads, out var minCompletionThreads);
            provenance["executor"] = new
            {
                name = ".NET ThreadPool",
                maxWorkerThreads,
                maxCompletionThreads,
                minWorkerThreads,
                minCompletionThreads,
                currentThreadCount = ThreadPool.ThreadCount,
                serverGc = System.Runtime.GCSettings.IsServerGC,
                gcLatencyMode = System.Runtime.GCSettings.LatencyMode.ToString(),
            };
            PerfMetricsSnapshot snapshot = new(
                2,
                config.runId,
                config.cellId,
                resetSeq,
                config.language,
                config.role,
                config.roleInstance,
                config.configHash,
                phase,
                window,
                PerfClock.Metadata,
                serialized,
                metrics,
                histograms,
                reasons,
                publicStatus,
                [],
                runtime,
                provenance
            );
            EnrichSnapshot?.Invoke(snapshot);
            return snapshot;
        }
    }

    public void Dispose()
    {
        localCounters.Dispose();
        sampler.Dispose();
    }
}
