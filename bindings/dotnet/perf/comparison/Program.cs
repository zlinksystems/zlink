using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Systems.Zlink;

if (
    args.Length != 6
    || args[0] is not ("send" or "request")
    || !int.TryParse(args[1], out int size)
    || size is not (1024 or 4096)
    || !int.TryParse(args[2], out int concurrency)
    || concurrency < 1
    || !int.TryParse(args[3], out int warmup)
    || warmup < 0
    || !int.TryParse(args[4], out int duration)
    || duration < 1
    || !int.TryParse(args[5], out int drainTimeoutMs)
    || drainTimeoutMs < 1
)
    throw new ArgumentException("expected mode size concurrency warmup duration drain-timeout-ms");

string mode = args[0];
string payload = Convert.ToBase64String(
    Enumerable.Range(0, size).Select(i => (byte)((31 * i + 17 * (i / 251) + 29) % 256)).ToArray()
);
string cellId = $"{mode}-{size}";
const long Nanoseconds = 1_000_000_000;
const int ReadyTimeoutMs = 10000;

// bindings/cpp/perf/multi/common/perf_stream_frame.hpp:14 (stream_poll_interval).
const int STREAM_POLL_INTERVAL_MS = 10;

using var context = Zlink.CreateContext();
using var socket = context.CreateStreamSocket();
socket.Options.ReceiveMode = StreamReceiveMode.Packet;
socket.Options.TcpNoDelay = true;
context.RecalculateAutoHwm();
socket.Bind("tcp://127.0.0.1:*");
Console.WriteLine(socket.Options.LastEndpoint);
Console.Out.Flush();

// The peer's READY packet supplies the route through the public receive contract.
using var packet = StreamPacket.Create();
long readyDeadline = Stopwatch.GetTimestamp() + ReadyTimeoutMs * Stopwatch.Frequency / 1000;
RoutingId route;
using var poller = Zlink.CreatePoller();
poller.Add(socket, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 0);
var events = new PollEvent[1];
while (true)
{
    if (socket.RecvPacket(packet, RecvFlags.DontWait))
    {
        if (packet.Body?.GetString() != "READY" || packet.RoutingId is not { } id)
            throw new InvalidDataException("invalid STREAM peer readiness packet");
        route = id;
        packet.Dispose();
        break;
    }
    if (Stopwatch.GetTimestamp() >= readyDeadline)
        throw new TimeoutException("STREAM connection readiness deadline exceeded");
    poller.Wait(events, TimeSpan.FromMilliseconds(STREAM_POLL_INTERVAL_MS));
}
context.RecalculateAutoHwm();
ulong sendHwmBytes = socket.Options.SendHighWaterMark;

// All logical streams are registered before the warmup clock starts.
long[] sequences = new long[concurrency];
var outstanding = new Dictionary<string, (int slot, long sequence, string phase)>();
using var sendCancellation = new CancellationTokenSource();
Task?[] latestAdmissions = new Task?[concurrency];
string[] admissionPhases = new string[concurrency];
long warmupStart = Stopwatch.GetTimestamp();
long measuredStart = warmupStart + warmup * Stopwatch.Frequency;
long measuredEnd = measuredStart + duration * Stopwatch.Frequency;
long drainEnd = measuredEnd + drainTimeoutMs * Stopwatch.Frequency / 1000;
long completed = 0;
long submitted = 0;
long warmupCompleted = 0;
int inFlight = 0;
int peakInFlight = 0;
int measuredPeak = 0;
double measuredArea = 0;

void ChangeInFlight(int delta, long now)
{
    if (now >= measuredStart && now < measuredEnd)
        measuredPeak = Math.Max(measuredPeak, Math.Max(inFlight, inFlight + delta));
    if (now >= measuredEnd)
        measuredPeak = Math.Max(measuredPeak, inFlight);
    measuredArea += delta * (double)(measuredEnd - Math.Clamp(now, measuredStart, measuredEnd));
    inFlight += delta;
}

void Submit(int slot)
{
    long now = Stopwatch.GetTimestamp();
    string phase = now < measuredStart ? "warmup" : "measured";
    long sequence = ++sequences[slot];
    string correlation = $"{cellId}/{phase}/{slot}/{sequence}";
    byte[] body = JsonSerializer.SerializeToUtf8Bytes(
        new
        {
            runId = "binding-comparison",
            cellId,
            resetSeq = phase == "warmup" ? "0" : "1",
            phase,
            clientId = slot,
            sequence = sequence.ToString(CultureInfo.InvariantCulture),
            correlationId = correlation,
            sentTicks = ((long)((Int128)now * Nanoseconds / Stopwatch.Frequency)).ToString(
                CultureInfo.InvariantCulture
            ),
            clockDomainId = "binding-dotnet-process",
            returnSpotId = (string?)null,
            returnChannel = (string?)null,
            payload,
        }
    );
    using var frame = PerfStreamFraming.BuildPacket(ReadOnlySpan<byte>.Empty, body);
    if (mode == "request")
        outstanding.Add(correlation, (slot, sequence, phase));
    long submittedAt = Stopwatch.GetTimestamp();
    Task admitted = socket.Send(route).Message(frame).Async(sendCancellation.Token).Admitted;
    submitted++;
    latestAdmissions[slot] = admitted;
    admissionPhases[slot] = phase;
    ChangeInFlight(1, submittedAt);
    peakInFlight = Math.Max(peakInFlight, inFlight);
}

Exception? runFailure = null;
try
{
    for (int slot = 0; slot < concurrency; ++slot)
        Submit(slot);

    while (Stopwatch.GetTimestamp() < measuredEnd || inFlight != 0)
    {
        poller.Wait(events, TimeSpan.Zero);
        bool progressed = false;
        long now = Stopwatch.GetTimestamp();
        if (now >= drainEnd)
            throw new TimeoutException($"STREAM drain deadline exceeded with {inFlight} in flight");

        for (int slot = 0; slot < concurrency; ++slot)
        {
            Task? admission = latestAdmissions[slot];
            if (admission is null || !admission.IsCompleted)
                continue;
            progressed = true;
            await admission;
            latestAdmissions[slot] = null;
            now = Stopwatch.GetTimestamp();
            if (mode == "send")
            {
                ChangeInFlight(-1, now);
                if (
                    admissionPhases[slot] == "measured"
                    && now >= measuredStart
                    && now < measuredEnd
                )
                    completed++;
                else if (admissionPhases[slot] == "warmup" && now < measuredStart)
                    warmupCompleted++;
                if (now < measuredEnd)
                    Submit(slot);
            }
        }

        if (mode == "request")
        {
            while (socket.RecvPacket(packet, RecvFlags.DontWait))
            {
                progressed = true;
                try
                {
                    using JsonDocument json = JsonDocument.Parse(
                        packet.Body!.AsReadOnlySpan().ToArray()
                    );
                    JsonElement reply = json.RootElement;
                    string correlation = reply.GetProperty("correlationId").GetString()!;
                    if (!outstanding.Remove(correlation, out var sent))
                        throw new InvalidDataException("unknown reply correlationId");
                    string Expected(string name) =>
                        name switch
                        {
                            "runId" => "binding-comparison",
                            "cellId" => cellId,
                            "resetSeq" => sent.phase == "warmup" ? "0" : "1",
                            "phase" => sent.phase,
                            "sequence" => sent.sequence.ToString(CultureInfo.InvariantCulture),
                            "correlationId" => correlation,
                            _ => throw new ArgumentException(name),
                        };
                    foreach (
                        string name in new[]
                        {
                            "runId",
                            "cellId",
                            "resetSeq",
                            "phase",
                            "sequence",
                            "correlationId",
                        }
                    )
                        if (reply.GetProperty(name).GetString() != Expected(name))
                            throw new InvalidDataException($"reply {name} mismatch");
                    if (
                        reply.GetProperty("clientId").GetInt32() != sent.slot
                        || reply.GetProperty("payload").GetString() != payload
                        || string.IsNullOrEmpty(reply.GetProperty("clockDomainId").GetString())
                        || !long.TryParse(
                            reply.GetProperty("receivedTicks").GetString(),
                            NumberStyles.AllowLeadingSign,
                            CultureInfo.InvariantCulture,
                            out _
                        )
                    )
                        throw new InvalidDataException(
                            "reply identity or canonical payload mismatch"
                        );
                    now = Stopwatch.GetTimestamp();
                    ChangeInFlight(-1, now);
                    if (sent.phase == "measured" && now >= measuredStart && now < measuredEnd)
                        completed++;
                    else if (sent.phase == "warmup" && now < measuredStart)
                        warmupCompleted++;
                    if (now < measuredEnd)
                        Submit(sent.slot);
                }
                finally
                {
                    packet.Dispose();
                }
            }
        }
        if (!progressed)
            poller.Wait(events, TimeSpan.FromMilliseconds(STREAM_POLL_INTERVAL_MS));
    }
}
catch (Exception error)
{
    runFailure = error;
    throw;
}
finally
{
    sendCancellation.Cancel();
    try
    {
        await Task.WhenAll(
                latestAdmissions
                    .Where(task => task is not null)
                    .Select(task => task!.ContinueWith(_ => { }))
            )
            .WaitAsync(TimeSpan.FromMilliseconds(drainTimeoutMs));
    }
    catch (TimeoutException) when (runFailure is not null)
    {
        // Keep the failure that caused cancellation when cleanup reaches its limit.
    }
}

if (peakInFlight != concurrency)
    throw new InvalidOperationException("requested and active logical concurrency differ");

string loadedCoreFile = File.ReadLines("/proc/self/maps")
    .Select(line => line.Split(' ', StringSplitOptions.RemoveEmptyEntries).Last())
    .Where(path => Path.GetFileName(path).StartsWith("libzlink.so", StringComparison.Ordinal))
    .Distinct()
    .Single();

Console.WriteLine(
    JsonSerializer.Serialize(
        new
        {
            mode,
            payloadSize = size,
            concurrency,
            peakInFlight,
            metrics = new Dictionary<string, object>
            {
                ["load.inflight.max"] = measuredPeak.ToString(CultureInfo.InvariantCulture),
                ["load.inflight.mean"] = measuredArea / (measuredEnd - measuredStart),
            },
            sendHwmBytes,
            warmupSeconds = warmup,
            durationSeconds = duration,
            drainTimeoutMs,
            completed,
            submitted,
            warmupCompleted,
            errors = 0,
            completionBoundary = mode == "send" ? "send-admission" : "typed-echo",
            loadedCoreFile,
            gc = new
            {
                server = System.Runtime.GCSettings.IsServerGC,
                concurrent = GC.GetConfigurationVariables().GetValueOrDefault("ConcurrentGC"),
                latencyMode = System.Runtime.GCSettings.LatencyMode.ToString(),
            },
        }
    )
);
