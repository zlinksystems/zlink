// SPDX-License-Identifier: MPL-2.0

using System.Diagnostics;
using System.Runtime.InteropServices;
using Systems.Zlink;

Environment.SetEnvironmentVariable("PERF_SINGLE_BATCH", null);
Environment.SetEnvironmentVariable("PERF_SINGLE_RCVTIMEO_MS", null);
Environment.SetEnvironmentVariable("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", null);
Environment.SetEnvironmentVariable("PERF_PART_COUNT", null);

CheckReqRepBatchDefaults();
CheckReceiveTimeout();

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

static void CheckReqRepBatchDefaults()
{
    (int Size, int Count)[] expected =
        [(64, 1024), (256, 1024), (1024, 1024), (4096, 466), (16384, 7), (65536, 1)];
    foreach (var (size, count) in expected)
        Require(PerfReqRep.DefaultBatchCount(size) == count,
            $"Expected a default REQREP batch of {count} for {size} bytes.");

    ExpectFailure<ArgumentOutOfRangeException>(() => PerfReqRep.DefaultBatchCount(128),
        "policy batch table");
    Console.WriteLine("PASS REQREP policy batch table and unknown size rejection");
}

static void CheckReceiveTimeout()
{
    const string variable = "PERF_SINGLE_RCVTIMEO_MS";
    Require(PerfOptions.CreateSingle("PAIR", "inproc", 64).RcvTimeoutMs == 200,
        "Expected a default receive timeout of 200 ms.");
    foreach (string value in new[] { "0", "-1", "invalid" })
    {
        Environment.SetEnvironmentVariable(variable, value);
        ExpectFailure<ArgumentException>(() => PerfOptions.CreateSingle("PAIR", "inproc", 64),
            "must be a positive integer");
    }

    Environment.SetEnvironmentVariable(variable, "25");
    Require(PerfOptions.CreateSingle("PAIR", "inproc", 64).RcvTimeoutMs == 25,
        "Expected the positive receive timeout override.");
    Environment.SetEnvironmentVariable(variable, null);
    Console.WriteLine("PASS single receive timeout requires a positive integer");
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

    Require(output.ToString().Contains("RESULT,dotnet,PAIR,inproc,64,throughput,1.000",
            StringComparison.Ordinal),
        $"Expected exactly one valid active message. Output: {output}");
    Console.WriteLine("PASS malformed parts, tail, length, and headers are excluded before a valid message");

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
