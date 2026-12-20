// SPDX-License-Identifier: MPL-2.0
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Systems.Zlink;

if (
    args.Length is not (4 or 9)
    || string.IsNullOrWhiteSpace(args[^2])
    || string.IsNullOrWhiteSpace(args[^1])
)
    throw new ArgumentException(
        "expected target or source workload arguments with run and cell IDs"
    );
if (args.Length == 4)
    RouterPeer.Run(args[0], int.Parse(args[1]), args[2], args[3]);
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
    poller.Add(socket, PollEventFlags.PollCompletion, 0);
    socket.Connect(endpoint);
    Comparison.Print(Comparison.Runtime());
    if (Console.ReadLine() != "START")
        throw new InvalidDataException("comparison start was not authorized");

    var payload = Comparison.Payload(size);
    var sequences = new ulong[concurrency];
    var streamRequests = new JsonObject[concurrency];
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

    async Task<(
        long Completed,
        double Seconds,
        ulong AppliedHwm,
        Dictionary<string, object> Metrics
    )> Window(string phase, int duration)
    {
        long completed = 0;
        long depthArea = 0;
        int active = 0;
        int windowPeak = 0;
        long start = Stopwatch.GetTimestamp();
        long end = start + duration * Stopwatch.Frequency;
        ulong appliedHwm = context.GetCoreHwmBudgetSnapshot().TotalAppliedHwmBytes;
        long deadline = end + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        using var drain = new CancellationTokenSource(
            Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), deadline)
        );
        await Task.WhenAll(Enumerable.Range(0, concurrency).Select(RunStream));
        peakInFlight = Math.Max(peakInFlight, windowPeak);
        return (
            completed,
            Stopwatch.GetElapsedTime(start, end).TotalSeconds,
            appliedHwm,
            new Dictionary<string, object>
            {
                ["load.inflight.max"] = windowPeak.ToString(CultureInfo.InvariantCulture),
                ["load.inflight.mean"] = depthArea / (double)(end - start),
            }
        );

        async Task RunStream(int clientId)
        {
            await Task.Yield();
            var dto = streamRequests[clientId];
            Comparison.SetPhase(dto, phase);
            while (Stopwatch.GetTimestamp() < end)
            {
                long issued = Stopwatch.GetTimestamp();
                var serial = checked(++sequences[clientId]).ToString(CultureInfo.InvariantCulture);
                using var message = Message.From(
                    Comparison.EncodeOperation(
                        dto,
                        cellId,
                        phase,
                        clientId,
                        serial,
                        Comparison.Ticks()
                    )
                );
                int depth = Interlocked.Increment(ref active);
                for (
                    int peak = Volatile.Read(ref windowPeak);
                    depth > peak;
                    peak = Volatile.Read(ref windowPeak)
                )
                {
                    if (Interlocked.CompareExchange(ref windowPeak, depth, peak) == peak)
                        break;
                }
                Interlocked.Increment(ref submitted);
                try
                {
                    if (mode == "request")
                    {
                        var reply = await Request(message, Comparison.Decode<EchoReply>)
                            .WaitAsync(drain.Token);
                        if (
                            reply.RunId != dto["runId"]!.GetValue<string>()
                            || reply.CellId != dto["cellId"]!.GetValue<string>()
                            || reply.ResetSeq != dto["resetSeq"]!.GetValue<string>()
                            || reply.Phase != dto["phase"]!.GetValue<string>()
                            || reply.ClientId != dto["clientId"]!.GetValue<int>()
                            || reply.Sequence != dto["sequence"]!.GetValue<string>()
                            || reply.CorrelationId != dto["correlationId"]!.GetValue<string>()
                            || reply.Payload != dto["payload"]!.GetValue<string>()
                            || !Comparison.ValidTicks(reply.ReceivedTicks)
                            || string.IsNullOrEmpty(reply.ClockDomainId)
                        )
                            throw new InvalidDataException("invalid echo reply");
                    }
                    else
                    {
                        await socket
                            .Send()
                            .Message(message)
                            .Async()
                            .Admitted.WaitAsync(drain.Token);
                    }
                    long terminal = Stopwatch.GetTimestamp();
                    if (terminal >= deadline)
                        throw new TimeoutException("comparison drain timed out");
                    if (terminal < end)
                        Interlocked.Increment(ref completed);
                    Interlocked.Add(ref depthArea, Math.Max(0, Math.Min(end, terminal) - issued));
                }
                finally
                {
                    Interlocked.Decrement(ref active);
                }
            }
        }
    }

    async Task Run()
    {
        await Barrier($"!start {runId} {concurrency}");
        await Window("warmup", warmupSeconds);
        await Barrier($"!reset {submitted}");
        var (completed, measuredSeconds, appliedHwm, metrics) = await Window(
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
                submitted,
                peakInFlight,
                metrics,
                gc = new
                {
                    server = System.Runtime.GCSettings.IsServerGC,
                    concurrent = GC.GetConfigurationVariables().GetValueOrDefault("ConcurrentGC"),
                    latencyMode = System.Runtime.GCSettings.LatencyMode.ToString(),
                },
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
    [property: JsonRequired] int ClientId,
    string Sequence,
    string CorrelationId
);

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

    internal static JsonObject StreamRequest(
        string runId,
        string cellId,
        int clientId,
        string payload
    ) =>
        JsonSerializer
            .SerializeToNode(
                new EchoRequest(
                    Identity(runId, cellId, "warmup", clientId, 0),
                    "0",
                    ClockDomain,
                    null,
                    null,
                    payload
                ),
                Json
            )!
            .AsObject();

    internal static void SetPhase(JsonObject request, string phase)
    {
        request["phase"] = phase;
        request["resetSeq"] = phase == "warmup" ? "0" : "1";
    }

    internal static byte[] EncodeOperation(
        JsonObject request,
        string cell,
        string phase,
        int stream,
        string sequence,
        string ticks
    )
    {
        request["sequence"] = sequence;
        request["correlationId"] = $"{cell}/{phase}/{stream}/{sequence}";
        request["sentTicks"] = ticks;
        return EncodeBytes(request);
    }

    internal static byte[] EncodeBytes<T>(T value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, Json);

    internal static Message Encode<T>(T value) => Message.From(EncodeBytes(value));

    internal static T Decode<T>(Message message) =>
        JsonSerializer.Deserialize<T>(message.AsReadOnlySpan(), Json)
        ?? throw new InvalidDataException("missing echo DTO");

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
