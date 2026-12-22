// SPDX-License-Identifier: MPL-2.0
using System.Diagnostics;
using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Systems.Zlink;

if (args.Length is not (5 or 9) || args.Any(string.IsNullOrWhiteSpace))
    throw new ArgumentException(
        "expected target or source workload arguments with run and cell IDs"
    );
if (args.Length == 5)
    RouterPeer.Run(args[0], int.Parse(args[1]), args[2], args[3], args[4]);
else
    await RunSource(
        args[0],
        int.Parse(args[1]),
        int.Parse(args[2]),
        int.Parse(args[3]),
        int.Parse(args[4]),
        int.Parse(args[5]),
        args[6],
        args[7],
        args[8]
    );

static async Task RunSource(
    string mode,
    int size,
    int concurrency,
    int warmupSeconds,
    int durationSeconds,
    int drainTimeoutMs,
    string endpoint,
    string runId,
    string cellId
)
{
    const int PollWaitMs = 10;
    using var context = Zlink.CreateContext();
    Comparison.ConfigureHwm(context);
    using var socket = context.CreateDealerSocket();
    using var poller = Zlink.CreatePoller();
    using var process = Process.GetCurrentProcess();
    poller.Add(socket, PollEventFlags.PollCompletion, 0);
    socket.Connect(endpoint);
    Comparison.Print(Comparison.Runtime());
    if (Console.ReadLine() != "START")
        throw new InvalidDataException("comparison start was not authorized");

    var payload = Comparison.Payload(size);
    var sequences = new ulong[concurrency];
    var streamRequests = new EchoRequest[concurrency];
    for (int clientId = 0; clientId < concurrency; clientId++)
        streamRequests[clientId] = Comparison.StreamRequest(runId, cellId, clientId, payload);
    var timeout = TimeSpan.FromMilliseconds(drainTimeoutMs);
    var events = new PollEvent[1];
    long submitted = 0;
    int peakInFlight = 0;

    async Task<T> Request<T>(Message message, Func<Message, T> decode)
    {
        var pending = socket.Request().Message(message).Timeout(timeout).Async();
        await Task.WhenAll(pending.Admitted, pending.Reply);
        var parts = await pending.Reply;
        try
        {
            return decode(parts.Single());
        }
        finally
        {
            foreach (var part in parts)
                part.Dispose();
        }
    }

    async Task Barrier(string command)
    {
        using var message = Message.From(command);
        if (await Request(message, part => part.GetString()).WaitAsync(timeout) != "OK")
            throw new InvalidDataException("invalid comparison barrier reply");
    }

    // Reads CPU time where the Framework's ProcessSampler does: when the window starts and when its
    // duration ends, before the drain.
    async Task<double> CpuSecondsUntil(long end)
    {
        var cpuStart = process.TotalProcessorTime;
        for (long now; (now = Stopwatch.GetTimestamp()) < end; )
            await Task.Delay(
                TimeSpan.FromMilliseconds(
                    Math.Ceiling(Stopwatch.GetElapsedTime(now, end).TotalMilliseconds)
                )
            );
        return (process.TotalProcessorTime - cpuStart).TotalSeconds;
    }

    async Task<(
        long Completed,
        double Seconds,
        double CpuSeconds,
        ulong AppliedHwm,
        Dictionary<string, object> Metrics
    )> Window(string phase, int duration)
    {
        long start = Stopwatch.GetTimestamp();
        long end = start + duration * Stopwatch.Frequency;
        var cpuSeconds = CpuSecondsUntil(end);
        ulong appliedHwm = context.GetCoreHwmBudgetSnapshot().TotalAppliedHwmBytes;
        long deadline = end + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        // Do not dispose drain so a late reply failure after timeout/abort cannot hit ObjectDisposedException.
        var drain = new CancellationTokenSource(
            Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), deadline)
        );
        var (completed, depthArea, windowSubmitted, windowPeak) = await Comparison.RunWindow(
            concurrency,
            end,
            deadline,
            phase,
            cellId,
            streamRequests,
            sequences,
            bytes =>
            {
                using var message = Message.From(bytes);
                if (mode == "request")
                {
                    var pending = socket.Request().Message(message).Timeout(timeout).Async();
                    return (pending.Admitted, (Task<IReadOnlyList<Message>>?)pending.Reply);
                }
                return (socket.Send().Message(message).Async().Admitted, null);
            },
            static parts =>
            {
                try
                {
                    return Comparison.Decode<EchoReply>(parts.Single());
                }
                finally
                {
                    foreach (var part in parts)
                        part.Dispose();
                }
            },
            drain
        );
        submitted += windowSubmitted;
        peakInFlight = Math.Max(peakInFlight, windowPeak);
        return (
            completed,
            Stopwatch.GetElapsedTime(start, end).TotalSeconds,
            await cpuSeconds,
            appliedHwm,
            new Dictionary<string, object>
            {
                ["load.inflight.max"] = windowPeak.ToString(CultureInfo.InvariantCulture),
                ["load.inflight.mean"] = depthArea / (double)(end - start),
            }
        );
    }

    async Task Run()
    {
        await Barrier($"!start {runId} {concurrency}");
        await Window("warmup", warmupSeconds);
        await Barrier($"!reset {submitted}");
        var (completed, measuredSeconds, sourceCpuSeconds, appliedHwm, metrics) = await Window(
            "measured",
            durationSeconds
        );
        await Barrier($"!stop {submitted}");
        Comparison.Print(
            new
            {
                mode,
                payloadSize = size,
                concurrency,
                warmupSeconds,
                durationSeconds,
                drainTimeoutMs,
                completed,
                measuredSeconds,
                sourceCpuSeconds,
                submitted,
                peakInFlight,
                metrics,
                gc = Comparison.GcMode(),
                errors = 0,
                sendHwmBytes = socket.Options.SendHighWaterMark,
                appliedHwmBytes = appliedHwm,
                completionBoundary = mode == "request" ? "typed-echo" : "send-admission",
            }
        );
    }

    var pollWait = TimeSpan.FromMilliseconds(PollWaitMs);
    var workload = Run();
    while (!workload.IsCompleted)
        poller.Wait(events, pollWait);
    await workload;
}

internal record EchoIdentity(
    string RunId,
    string CellId,
    string ResetSeq,
    string Phase,
    int ClientId,
    string Sequence,
    string CorrelationId
)
{
    public string RunId { get; init; } = RunId;
    public string CellId { get; init; } = CellId;
    public string ResetSeq { get; set; } = ResetSeq;
    public string Phase { get; set; } = Phase;

    [JsonRequired]
    public int ClientId { get; init; } = ClientId;
    public string Sequence { get; set; } = Sequence;
    public string CorrelationId { get; set; } = CorrelationId;
}

[method: JsonConstructor]
internal sealed record EchoRequest(
    string RunId,
    string CellId,
    string ResetSeq,
    string Phase,
    int ClientId,
    string Sequence,
    string CorrelationId,
    string SentTicks,
    string ClockDomainId,
    string? ReturnSpotId,
    string? ReturnChannel,
    string Payload
) : EchoIdentity(RunId, CellId, ResetSeq, Phase, ClientId, Sequence, CorrelationId)
{
    public string SentTicks { get; set; } = SentTicks;
    public string ClockDomainId { get; init; } = ClockDomainId;
    public string? ReturnSpotId { get; init; } = ReturnSpotId;
    public string? ReturnChannel { get; init; } = ReturnChannel;
    public string Payload { get; init; } = Payload;

    internal EchoRequest(
        EchoIdentity id,
        string ticks,
        string domain,
        string? spot,
        string? channel,
        string payload
    )
        : this(
            id.RunId,
            id.CellId,
            id.ResetSeq,
            id.Phase,
            id.ClientId,
            id.Sequence,
            id.CorrelationId,
            ticks,
            domain,
            spot,
            channel,
            payload
        ) { }
}

[method: JsonConstructor]
internal sealed record EchoReply(
    string RunId,
    string CellId,
    string ResetSeq,
    string Phase,
    int ClientId,
    string Sequence,
    string CorrelationId,
    string ReceivedTicks,
    string ClockDomainId,
    string Payload
) : EchoIdentity(RunId, CellId, ResetSeq, Phase, ClientId, Sequence, CorrelationId)
{
    internal EchoReply(EchoIdentity id, string ticks, string domain, string payload)
        : this(
            id.RunId,
            id.CellId,
            id.ResetSeq,
            id.Phase,
            id.ClientId,
            id.Sequence,
            id.CorrelationId,
            ticks,
            domain,
            payload
        ) { }
}

internal static class Comparison
{
    internal static void ConfigureHwm(IContext context)
    {
        context.Options.CoreHwmProfile = AutoHwmProfile.Balanced;
        context.Options.CoreHwmMemoryLimitBytes = 0;
        context.Options.CoreHwmBudgetBytes = 0;
        context.Options.AutoHwmEnabled = true;
        context.RecalculateAutoHwm();
    }

    internal const string ClockDomain = "binding-dotnet-monotonic";
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = false,
        NumberHandling = JsonNumberHandling.Strict,
    };

    internal static string Ticks() =>
        checked(
            (long)((Int128)Stopwatch.GetTimestamp() * 1_000_000_000 / Stopwatch.Frequency)
        ).ToString(CultureInfo.InvariantCulture);

    internal static bool ValidTicks(string value) =>
        long.TryParse(
            value,
            NumberStyles.AllowLeadingSign,
            CultureInfo.InvariantCulture,
            out var ticks
        )
        && value == ticks.ToString(CultureInfo.InvariantCulture);

    internal static EchoIdentity Identity(
        string runId,
        string cellId,
        string phase,
        int slot,
        ulong sequence
    ) =>
        new(
            runId,
            cellId,
            phase == "warmup" ? "0" : "1",
            phase,
            slot,
            sequence.ToString(CultureInfo.InvariantCulture),
            $"{cellId}/{phase}/{slot}/{sequence}"
        );

    internal static string Payload(int size) =>
        Convert.ToBase64String(
            Enumerable
                .Range(0, size)
                .Select(i => (byte)((31 * i + 17 * (i / 251) + 29) % 256))
                .ToArray()
        );

    internal static EchoRequest StreamRequest(
        string runId,
        string cellId,
        int clientId,
        string payload
    ) => new(Identity(runId, cellId, "warmup", clientId, 0), "0", ClockDomain, null, null, payload);

    internal static void SetPhase(EchoRequest request, string phase)
    {
        request.Phase = phase;
        request.ResetSeq = phase == "warmup" ? "0" : "1";
    }

    internal static byte[] EncodeOperation(
        EchoRequest request,
        string cell,
        string phase,
        int stream,
        string sequence,
        string ticks
    )
    {
        request.Sequence = sequence;
        request.CorrelationId = $"{cell}/{phase}/{stream}/{sequence}";
        request.SentTicks = ticks;
        return EncodeBytes(request);
    }

    internal static void ValidateReply(
        EchoRequest request,
        EchoReply reply,
        string sequence,
        string correlationId
    )
    {
        if (
            reply.RunId != request.RunId
            || reply.CellId != request.CellId
            || reply.ResetSeq != request.ResetSeq
            || reply.Phase != request.Phase
            || reply.ClientId != request.ClientId
            || reply.Sequence != sequence
            || reply.CorrelationId != correlationId
            || reply.Payload != request.Payload
            || !ValidTicks(reply.ReceivedTicks)
            || string.IsNullOrEmpty(reply.ClockDomainId)
        )
            throw new InvalidDataException("invalid echo reply");
    }

    internal static async Task<(
        long Completed,
        long DepthArea,
        long Submitted,
        int PeakInFlight
    )> RunWindow<TReply>(
        int concurrency,
        long end,
        long deadline,
        string phase,
        string cellId,
        EchoRequest[] streamRequests,
        ulong[] sequences,
        Func<byte[], (Task Admitted, Task<TReply>? Reply)> submit,
        Func<TReply, EchoReply> decodeAndDispose,
        CancellationTokenSource drain
    )
    {
        long completed = 0;
        long depthArea = 0;
        long submitted = 0;
        // The window holds one count until every stream has ended, so an idle moment is not the end.
        int open = 1;
        int windowPeak = 0;
        Exception? firstError = null;
        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            // The only wait on the drain token: it ends the window at the first failure or at the
            // deadline, even while streams are blocked on admission.
            await EndOfOperations().WaitAsync(drain.Token);
        }
        catch (OperationCanceledException)
        {
            // Keeps the first failure when that is what canceled the wait.
            RecordFailure(new TimeoutException("comparison drain timed out"));
        }
        if (Volatile.Read(ref firstError) is { } failure)
            ExceptionDispatchInfo.Throw(failure);
        return (completed, depthArea, submitted, windowPeak);

        async Task EndOfOperations()
        {
            await Task.WhenAll(Enumerable.Range(0, concurrency).Select(RunStream));
            Release();
            await drained.Task;
        }

        void RecordFailure(Exception error)
        {
            if (Interlocked.CompareExchange(ref firstError, error, null) is null)
                drain.Cancel();
        }

        void Release()
        {
            if (Interlocked.Decrement(ref open) == 0)
                drained.SetResult();
        }

        void RecordCompletion(long issued)
        {
            long terminal = Stopwatch.GetTimestamp();
            if (terminal >= deadline)
                throw new TimeoutException("comparison drain timed out");
            if (terminal < end)
                Interlocked.Increment(ref completed);
            Interlocked.Add(ref depthArea, Math.Max(0, Math.Min(end, terminal) - issued));
        }

        void UpdatePeak(int depth)
        {
            for (
                int peak = Volatile.Read(ref windowPeak);
                depth > peak;
                peak = Volatile.Read(ref windowPeak)
            )
            {
                if (Interlocked.CompareExchange(ref windowPeak, depth, peak) == peak)
                    break;
            }
        }

        async Task ObserveReply(
            Task<TReply> replyTask,
            EchoRequest dto,
            string sequence,
            string correlationId,
            long issued
        )
        {
            try
            {
                var raw = await replyTask.ConfigureAwait(false);
                var reply = decodeAndDispose(raw);
                ValidateReply(dto, reply, sequence, correlationId);
                RecordCompletion(issued);
            }
            catch (Exception error)
            {
                RecordFailure(error);
            }
            finally
            {
                Release();
            }
        }

        async Task RunStream(int clientId)
        {
            await Task.Yield();
            var dto = streamRequests[clientId];
            SetPhase(dto, phase);
            while (Stopwatch.GetTimestamp() < end && Volatile.Read(ref firstError) is null)
            {
                long issued = Stopwatch.GetTimestamp();
                var serial = checked(++sequences[clientId]).ToString(CultureInfo.InvariantCulture);
                var encoded = EncodeOperation(dto, cellId, phase, clientId, serial, Ticks());
                // Capture per-operation identity before submit because reused requests advance at admission.
                var correlationId = dto.CorrelationId;
                UpdatePeak(Interlocked.Increment(ref open) - 1);
                Interlocked.Increment(ref submitted);
                bool replyEndsOperation = false;
                bool admittedInline = false;
                try
                {
                    var (admitted, reply) = submit(encoded);
                    if (reply is not null)
                    {
                        replyEndsOperation = true;
                        _ = ObserveReply(reply, dto, serial, correlationId, issued);
                    }
                    admittedInline = admitted.IsCompleted;
                    await admitted.ConfigureAwait(false);
                    if (!replyEndsOperation)
                        RecordCompletion(issued);
                }
                catch (Exception error)
                {
                    RecordFailure(error);
                    return;
                }
                finally
                {
                    if (!replyEndsOperation)
                        Release();
                }
                if (admittedInline)
                    // Release the worker thread so completions and other streams run.
                    await Task.Yield();
            }
        }
    }

    internal static byte[] EncodeBytes<T>(T value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, Json);

    internal static Message Encode<T>(T value) => Message.From(EncodeBytes(value));

    internal static T Decode<T>(Message message) =>
        JsonSerializer.Deserialize<T>(message.AsReadOnlySpan(), Json)
        ?? throw new InvalidDataException("missing echo DTO");

    internal static object GcMode() =>
        new
        {
            server = System.Runtime.GCSettings.IsServerGC,
            concurrent = GC.GetConfigurationVariables().GetValueOrDefault("ConcurrentGC"),
            latencyMode = System.Runtime.GCSettings.LatencyMode.ToString(),
        };

    internal static Dictionary<string, string> Runtime() =>
        new()
        {
            ["loadedCoreFile"] = File.ReadLines("/proc/self/maps")
                .Where(line => line.Contains("/libzlink.so", StringComparison.Ordinal))
                .Select(line => line[line.IndexOf('/')..])
                .Distinct()
                .Single(),
            ["loadedBindingFile"] = typeof(Zlink).Assembly.Location,
        };

    internal static void Print<T>(T record)
    {
        Console.WriteLine(JsonSerializer.Serialize(record, Json));
        Console.Out.Flush();
    }
}
