// SPDX-License-Identifier: MPL-2.0

using System.Diagnostics;
using System.Runtime.InteropServices;
using Systems.Zlink;

Environment.SetEnvironmentVariable("PERF_SINGLE_BATCH", null);
Environment.SetEnvironmentVariable("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", null);
Environment.SetEnvironmentVariable("PERF_PART_COUNT", null);

CheckSocketTimeouts();

var options = PerfOptions.CreateSingle("PAIR", "inproc", 64) with
{
    DurationSeconds = 1,
    LatencySampleCap = 16,
};
using var context = SingleSockets.CreateContext(options);
using var sender = context.CreatePairSocket();
using var receiver = context.CreatePairSocket();
foreach (var socket in new ISocket[] { sender, receiver })
{
    socket.Options.SendHighWaterMark = 0;
    socket.Options.ReceiveHighWaterMark = 0;
}

CheckHwmReadback(options, sender, receiver);
CheckMalformedMessages(options, sender, receiver);
CheckZeroValidMessages(options, sender, receiver);
CheckBatchFinishTimeout(options, sender, receiver);

static void CheckSocketTimeouts()
{
    const string receive = "PERF_SINGLE_RCVTIMEO_MS";
    const string send = "PERF_SINGLE_SNDTIMEO_MS";
    const string pubsub = "PERF_SINGLE_PUBSUB_RCVTIMEO_MS";
    foreach (string name in new[] { receive, send, pubsub })
        Environment.SetEnvironmentVariable(name, null);

    try
    {
        Check("PAIR", 200, 200);
        Environment.SetEnvironmentVariable(receive, "25");
        Environment.SetEnvironmentVariable(send, "30");
        Check("PAIR", 25, 30);
        Check("PUBSUB", 25, 30);
        Environment.SetEnvironmentVariable(pubsub, "40");
        Check("PUBSUB", 40, 30);
        Check("PAIR", 25, 30);

        foreach (string name in new[] { receive, send, pubsub })
        {
            foreach (string invalid in new[] { "0", "-1", "invalid", "2147483648" })
            {
                Environment.SetEnvironmentVariable(name, invalid);
                ExpectFailure<ArgumentException>(() => PerfOptions.CreateSingle("PUBSUB", "inproc", 64),
                    $"{name} must be an integer greater than zero.");
            }
            Environment.SetEnvironmentVariable(name, null);
        }
    }
    finally
    {
        foreach (string name in new[] { receive, send, pubsub })
            Environment.SetEnvironmentVariable(name, null);
    }
    Console.WriteLine("PASS single receive and send timeouts share a positive default and reject invalid values");

    static void Check(string pattern, int receiveMs, int sendMs)
    {
        var options = PerfOptions.CreateSingle(pattern, "inproc", 64);
        Require(options.RcvTimeoutMs == receiveMs && options.SndTimeoutMs == sendMs,
            $"Expected {pattern} receive and send timeouts of {receiveMs} and {sendMs} ms.");
    }
}

static void CheckHwmReadback(PerfOptions options, ISocket sender, ISocket receiver)
{
    foreach (var socket in new[] { sender, receiver })
    {
        socket.Options.SendHighWaterMark = 1;
        RequireHwmRejected();
        socket.Options.SendHighWaterMark = 0;

        socket.Options.ReceiveHighWaterMark = 1;
        RequireHwmRejected();
        socket.Options.ReceiveHighWaterMark = 0;
    }

    receiver.Options.ReceiveHighWaterMark = 1;
    Environment.SetEnvironmentVariable("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", "1");
    try
    {
        var batch = new SingleBatch(options);
        ExpectFailure<InvalidOperationException>(() => batch.Run(sender, receiver,
            () => throw new InvalidOperationException("Entered warmup with manual overrides.")),
            "Entered warmup with manual overrides");
    }
    finally
    {
        Environment.SetEnvironmentVariable("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", null);
        receiver.Options.ReceiveHighWaterMark = 0;
    }
    Console.WriteLine("PASS nonzero HWM readback fails before warmup unless manually allowed");

    void RequireHwmRejected()
    {
        var batch = new SingleBatch(options);
        ExpectFailure<InvalidOperationException>(() => batch.Run(sender, receiver,
            () => throw new InvalidOperationException("Entered warmup before checking HWM.")),
            "HWM readback (0, 0)");
    }
}

static void CheckMalformedMessages(PerfOptions options, ISocket sender, ISocket receiver)
{
    var batch = new SingleBatch(options);
    bool submitted = false;
    using var output = new StringWriter();
    var previous = Console.Out;
    try
    {
        Console.SetOut(output);
        Require(batch.Run(sender, receiver, SubmitTestBatch) == 0, "Single batch run failed.");
    }
    finally
    {
        Console.SetOut(previous);
    }

    Require(output.ToString().Contains("RESULT,dotnet,PAIR,inproc,64,throughput,2.000",
            StringComparison.Ordinal),
        $"Expected exactly two valid active messages. Output: {output}");
    Console.WriteLine("PASS malformed records are excluded and valid headers count across sequence gaps");

    void SubmitTestBatch()
    {
        if (submitted)
        {
            Thread.Sleep(1);
            return;
        }

        var stamped = batch.StampPayload();
        Require(TryDecodeMetricHeader(stamped, out var header), "Invalid fixture header.");
        if (header.Phase == 0)
        {
            Thread.Sleep(1);
            return;
        }

        using var valid = Message.From(stamped);
        using var validWithFutureTimestamp = Message.From(stamped);
        StampMetricHeader(validWithFutureTimestamp.AsSpan(), header.RunId, header.Phase,
            options.Size, header.Seq + 1000, header.SentTsNs + 60_000_000_000UL);
        using var empty = Message.Allocate(0);
        using var nonempty = Message.Allocate(1);
        using var wrongLength = Message.From(stamped[..^1]);
        using var wrongSize = Message.From(stamped);
        StampMetricHeader(wrongSize.AsSpan(), header.RunId, header.Phase,
            options.Size + 1, header.Seq, header.SentTsNs);
        using var wrongMagic = Message.From(stamped);
        wrongMagic.AsSpan()[0] ^= 0xff;
        using var wrongTimestamp = Message.From(stamped);
        // The wire timestamp is the last eight bytes of the metric header.
        long negativeTimestamp = -1;
        MemoryMarshal.Write(wrongTimestamp.AsSpan()[(PerfMetricHeaderSize - sizeof(long))..],
            in negativeTimestamp);

        long receivedAt = Stopwatch.GetTimestamp();
        batch.Record([valid], receivedAt);
        batch.Record([valid, nonempty], receivedAt);
        batch.Record([wrongLength, empty], receivedAt);
        batch.Record([wrongSize, empty], receivedAt);
        batch.Record([wrongMagic, empty], receivedAt);
        batch.Record([wrongTimestamp, empty], receivedAt);
        batch.Record([valid, empty], receivedAt);
        batch.Record([validWithFutureTimestamp, empty], receivedAt);
        submitted = true;
    }
}

static void CheckZeroValidMessages(PerfOptions options, ISocket sender, ISocket receiver)
{
    var batch = new SingleBatch(options);
    ExpectFailure<InvalidOperationException>(
        () => batch.Run(sender, receiver, () => Thread.Sleep(1)),
        "Active window received no valid messages");
    Console.WriteLine("PASS zero active valid messages fails");
}

static void CheckBatchFinishTimeout(PerfOptions options, IPairSocket sender, IPairSocket receiver)
{
    SingleSockets.Connect(options, receiver, sender);
    using var received = Received.Create();
    using var poller = Zlink.CreatePoller();
    poller.Add(receiver, PollEventFlags.PollIn, 0);
    var events = new PollEvent[1];
    SingleBatch.ReceivePart receive = flags =>
        receiver.Recv(received, flags) ? received.Parts : null;

    foreach (bool sendFirst in new[] { false, true })
    {
        var batch = new SingleBatch(options, 2);
        long activeStarted = 0;
        bool enteredFinish = false;

        ExpectFailure<TimeoutException>(() => batch.Run(sender, receiver, () =>
        {
            var payload = batch.StampPayload();
            Require(TryDecodeMetricHeader(payload, out var header), "Invalid fixture header.");
            if (header.Phase == 0)
            {
                Require(batch.BatchWaitTimeout() == Timeout.InfiniteTimeSpan, "Warmup wait must be unbounded.");
                Thread.Sleep(1);
                return;
            }

            activeStarted = Stopwatch.GetTimestamp();
            Require(batch.BatchWaitTimeout() == Timeout.InfiniteTimeSpan, "Active wait must be unbounded.");
            if (sendFirst)
            {
                SingleBatch.RequireSent(PerfSocketIo.SendMeasurement(sender, payload));
                batch.ReceiveBatchGap(receive, poller, events);
            }

            // Leave the first or second message missing when the batch crosses into finish.
            Thread.Sleep(TimeSpan.FromSeconds(options.DurationSeconds));
            TimeSpan finishWait = batch.BatchWaitTimeout();
            Require(finishWait > TimeSpan.Zero && finishWait <= TimeSpan.FromMilliseconds(options.RcvTimeoutMs),
                $"Expected a bounded finish wait, got {finishWait.TotalMilliseconds:F0} ms.");
            enteredFinish = true;
            batch.ReceiveBatchGap(receive, poller, events);
        }), "Timed out finishing the receive batch.");

        double elapsedMs = Stopwatch.GetElapsedTime(activeStarted).TotalMilliseconds;
        Require(enteredFinish && elapsedMs >= options.DurationSeconds * 1000 + options.RcvTimeoutMs - 50,
            $"Receive gap failed before the batch finish window ({elapsedMs:F0} ms).");
        string position = sendFirst ? "remainder" : "first";
        Console.WriteLine($"PASS unbounded active wait and bounded {position} receive during batch finish ({elapsedMs:F0} ms)");
    }
}

static void ExpectFailure<T>(Action run, string message) where T : Exception
{
    try
    {
        run();
    }
    catch (T exception) when (exception.Message.Contains(message, StringComparison.Ordinal))
    {
        return;
    }

    throw new InvalidOperationException($"Expected {typeof(T).Name} containing '{message}'.");
}

static void Require(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}
