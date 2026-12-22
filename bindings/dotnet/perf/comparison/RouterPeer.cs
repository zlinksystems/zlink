// SPDX-License-Identifier: MPL-2.0
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading.Channels;
using Systems.Zlink;

internal sealed class RouterPeer(
    IRouterSocket socket,
    string mode,
    string runId,
    string cellId,
    string payload
)
{
    // Messages received but not yet handled, per worker: the Framework's default (Balanced)
    // Application job queue limit per CPU.
    private const int MessagesPerWorker = 128;
    private static readonly TimeSpan? ReceiveForever = null;

    // Only the receiving thread writes these, and only while no message is being handled.
    private string phase = "warmup";
    private int streams;

    internal static bool IsValidRequest(
        EchoRequest request,
        string runId,
        string cellId,
        string phase,
        int streams,
        string payload
    ) =>
        request.RunId == runId
        && request.CellId == cellId
        && request.ResetSeq == (phase == "warmup" ? "0" : "1")
        && request.Phase == phase
        && request.ClientId >= 0
        && request.ClientId < streams
        && ulong.TryParse(request.Sequence, NumberStyles.None, CultureInfo.InvariantCulture, out _)
        // Sequences start at 1 and are written without leading zeros; TryParse ignores trailing NULs.
        && request.Sequence[0] != '0'
        && request.Sequence[^1] != '\0'
        && request.CorrelationId == $"{cellId}/{phase}/{request.ClientId}/{request.Sequence}"
        && Comparison.ValidTicks(request.SentTicks)
        && !string.IsNullOrEmpty(request.ClockDomainId)
        && request.ReturnSpotId is null
        && request.ReturnChannel is null
        && request.Payload == payload;

    internal static void Run(string mode, int size, string runId, string cellId, string handling)
    {
        int workers = handling switch
        {
            "receive-thread" => 0,
            "workers" => Environment.ProcessorCount,
            _ => throw new ArgumentException($"unknown target handling: {handling}"),
        };
        using var context = Zlink.CreateContext();
        Comparison.ConfigureHwm(context);
        using var socket = context.CreateRouterSocket();
        socket.Options.ReceiveTimeout = ReceiveForever;
        using var process = Process.GetCurrentProcess();
        socket.Bind("tcp://127.0.0.1:*");
        var ready = Comparison.Runtime();
        ready["endpoint"] = socket.Options.LastEndpoint;
        Comparison.Print(ready);

        long measureStart = 0;
        TimeSpan cpuStart = default;
        ulong appliedHwm = 0;
        var peer = new RouterPeer(socket, mode, runId, cellId, Comparison.Payload(size));
        var (total, measured) = peer.Serve(
            received => socket.Recv(received),
            peer.Handle,
            workers,
            () =>
            {
                cpuStart = process.TotalProcessorTime;
                measureStart = Stopwatch.GetTimestamp();
                appliedHwm = context.GetCoreHwmBudgetSnapshot().TotalAppliedHwmBytes;
            }
        );
        double elapsed = Stopwatch.GetElapsedTime(measureStart).TotalSeconds;
        long bytes = measured * size;
        Comparison.Print(
            new
            {
                peerMeasurementSeconds = elapsed,
                peerCpuCores = (process.TotalProcessorTime - cpuStart).TotalSeconds / elapsed,
                sendHwmBytes = socket.Options.SendHighWaterMark,
                appliedHwmBytes = appliedHwm,
                peerFramesReceived = measured,
                peerFramesTotal = total,
                peerBytesReceived = bytes,
                peerFramesPerSecond = measured / elapsed,
                peerBytesPerSecond = bytes / elapsed,
                targetHandling = handling,
                targetWorkers = workers,
                targetQueueLimit = workers == 0 ? (int?)null : QueueLimit(workers),
                gc = Comparison.GcMode(),
            }
        );
    }

    private static int QueueLimit(int workers) => MessagesPerWorker * workers;

    // Checks one workload message and answers it. Both structures call this and nothing else.
    internal void Handle(Received received, string? receivedTicks)
    {
        if (streams == 0 || (received.ReplyToken is not null) != (mode == "request"))
            throw new InvalidDataException("unexpected workload operation kind");
        var request = Comparison.Decode<EchoRequest>(received.Parts.Single());
        if (!IsValidRequest(request, runId, cellId, phase, streams, payload))
            throw new InvalidDataException("invalid request identity or payload");
        if (received.ReplyToken is null)
            return;
        using var echo = Comparison.Encode(
            new EchoReply(request, receivedTicks!, Comparison.ClockDomain, request.Payload)
        );
        received.Reply().Message(echo).Submit();
    }

    // Receives until the source stops the run. Zero workers handles each message on this thread.
    internal (long Total, long Measured) Serve(
        Func<Received, bool> receive,
        Action<Received, string?> handle,
        int workers,
        Action measurementStarted
    )
    {
        if (workers > 0)
            return ServeWithWorkers(receive, handle, workers, measurementStarted);
        using var received = Received.Create();
        long handled = 0;
        return ReceiveUntilStop(
            receive,
            received,
            (message, ticks) =>
            {
                handle(message, ticks);
                handled++;
                return message;
            },
            () => handled,
            measurementStarted
        );
    }

    private (long Total, long Measured) ServeWithWorkers(
        Func<Received, bool> receive,
        Action<Received, string?> handle,
        int workers,
        Action measurementStarted
    )
    {
        // These envelopes are the only ones, so their number is the queue limit: with none empty,
        // the receiving thread waits and further messages stay in the socket.
        var envelopes = new Received[QueueLimit(workers)];
        var empty = Channel.CreateUnbounded<Received>(
            // Wakes the receiving thread directly; the workers can occupy every pool thread.
            new() { SingleReader = true, AllowSynchronousContinuations = true }
        );
        var work = Channel.CreateUnbounded<(Received Message, string? Ticks)>(
            new() { SingleWriter = true }
        );
        for (int i = 0; i < envelopes.Length; i++)
            empty.Writer.TryWrite(envelopes[i] = Received.Create());
        var counts = new WorkerCount[workers];
        for (int i = 0; i < workers; i++)
        {
            int worker = i;
            _ = Task.Run(() => HandleMessages(worker));
        }

        var result = ReceiveUntilStop(
            receive,
            TakeEmpty(),
            (message, ticks) =>
            {
                work.Writer.TryWrite((message, ticks));
                return TakeEmpty();
            },
            WaitUntilAllHandled,
            measurementStarted
        );
        work.Writer.Complete();
        foreach (var envelope in envelopes)
            envelope.Dispose();
        return result;

        async Task HandleMessages(int worker)
        {
            try
            {
                await foreach (var (message, ticks) in work.Reader.ReadAllAsync())
                {
                    handle(message, ticks);
                    counts[worker].Handled++;
                    empty.Writer.TryWrite(message);
                }
            }
            catch (Exception error)
            {
                // The receiving thread may be blocked in Recv and cannot report this.
                Environment.FailFast(error.Message, error);
            }
        }

        Received TakeEmpty() =>
            empty.Reader.TryRead(out var envelope)
                ? envelope
                : empty.Reader.ReadAsync().AsTask().GetAwaiter().GetResult();

        long WaitUntilAllHandled()
        {
            // The receiving thread already holds one empty envelope.
            var others = new Received[envelopes.Length - 1];
            for (int i = 0; i < others.Length; i++)
                others[i] = TakeEmpty();
            foreach (var envelope in others)
                empty.Writer.TryWrite(envelope);
            return counts.Sum(count => count.Handled);
        }
    }

    // One cache line pair per worker, so counting does not share a line between workers.
    [StructLayout(LayoutKind.Sequential, Size = 128)]
    private struct WorkerCount
    {
        internal long Handled;
    }

    // Decides every control command. dispatch hands one message over and returns the envelope for
    // the next receive; waitUntilAllHandled returns how many messages have been handled so far.
    private (long Total, long Measured) ReceiveUntilStop(
        Func<Received, bool> receive,
        Received received,
        Func<Received, string?, Received> dispatch,
        Func<long> waitUntilAllHandled,
        Action measurementStarted
    )
    {
        long warmupTotal = 0;
        (string Command, long Total, RoutingId Route, ReplyToken Token)? barrier = null;
        while (receive(received))
        {
            var receivedTicks = mode == "request" ? Comparison.Ticks() : null;
            bool isControl = received.FirstPart().AsReadOnlySpan().StartsWith("!"u8);
            if (!isControl)
            {
                received = dispatch(received, receivedTicks);
                if (barrier is null)
                    continue;
            }
            long total = waitUntilAllHandled();
            if (isControl)
            {
                var control = received.Parts.Single().GetString().Split(' ');
                if (
                    barrier is not null
                    || received.RoutingId is not { } route
                    || received.ReplyToken is not { } token
                )
                    throw new InvalidDataException("invalid comparison barrier");
                switch (control)
                {
                    case ["!start", var id, var count]
                        when streams == 0
                            && id == runId
                            && int.TryParse(count, out streams)
                            && streams > 0:
                        Acknowledge(route, token);
                        break;
                    case [var command, var count]
                        when streams > 0
                            && (command, phase) is ("!reset", "warmup") or ("!stop", "measured")
                            && long.TryParse(count, out var expected)
                            && expected >= 0:
                        barrier = (command, expected, route, token);
                        break;
                    default:
                        throw new InvalidDataException("unexpected comparison barrier");
                }
            }
            if (barrier is not { } pending)
                continue;
            if (total > pending.Total)
                throw new InvalidDataException(
                    "target validated more operations than source submitted"
                );
            if (total != pending.Total)
                continue;
            Acknowledge(pending.Route, pending.Token);
            if (pending.Command == "!stop")
                return (total, total - warmupTotal);
            warmupTotal = total;
            phase = "measured";
            measurementStarted();
            barrier = null;
        }
        throw new InvalidDataException("target receive ended before stop");
    }

    private void Acknowledge(RoutingId route, ReplyToken token)
    {
        using var reply = Message.From("OK");
        socket.Reply(route, token).Message(reply).Submit();
    }
}
