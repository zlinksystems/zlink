// SPDX-License-Identifier: MPL-2.0
using System.Diagnostics;
using System.Globalization;
using Systems.Zlink;

internal static class RouterPeer
{
    private static readonly TimeSpan? ReceiveForever = null;

    internal static void Run(string mode, int size, string runId, string cellId)
    {
        using var context = Zlink.CreateContext();
        Comparison.ConfigureHwm(context);
        using var socket = context.CreateRouterSocket();
        socket.Options.ReceiveTimeout = ReceiveForever;
        using var received = Received.Create();
        using var process = Process.GetCurrentProcess();
        socket.Bind("tcp://127.0.0.1:*");
        var ready = Comparison.Runtime();
        ready["endpoint"] = socket.Options.LastEndpoint;
        Comparison.Print(ready);

        var payload = Comparison.Payload(size);
        int streams = 0;
        string phase = "warmup";
        long total = 0;
        long measured = 0;
        long measureStart = 0;
        TimeSpan cpuStart = default;
        ulong appliedHwm = 0;
        (string Command, long Total, RoutingId Route, ReplyToken Token)? barrier = null;
        while (socket.Recv(received))
        {
            var receivedTicks = Comparison.Ticks();
            var part = received.Parts.Single();
            if (part.AsReadOnlySpan().StartsWith("!"u8))
            {
                var control = part.GetString().Split(' ');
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
            else
            {
                if (streams == 0 || (received.ReplyToken is not null) != (mode == "request"))
                    throw new InvalidDataException("unexpected workload operation kind");
                var request = Comparison.Decode<EchoRequest>(part);
                if (
                    request.ClientId < 0
                    || request.ClientId >= streams
                    || !ulong.TryParse(
                        request.Sequence,
                        NumberStyles.None,
                        CultureInfo.InvariantCulture,
                        out var seq
                    )
                    || seq == 0
                )
                    throw new InvalidDataException("invalid stream identity");
                var id = Comparison.Identity(runId, cellId, phase, request.ClientId, seq);
                var expected = new EchoRequest(
                    id,
                    request.SentTicks,
                    request.ClockDomainId,
                    null,
                    null,
                    payload
                );
                if (
                    request != expected
                    || !Comparison.ValidTicks(request.SentTicks)
                    || string.IsNullOrEmpty(request.ClockDomainId)
                )
                    throw new InvalidDataException("invalid request identity or payload");
                total++;
                if (phase == "measured")
                    measured++;
                if (received.ReplyToken is not null)
                {
                    using var echo = Comparison.Encode(
                        new EchoReply(id, receivedTicks, Comparison.ClockDomain, request.Payload)
                    );
                    received.Reply().Message(echo).Submit();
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
            {
                double elapsed = Stopwatch.GetElapsedTime(measureStart).TotalSeconds;
                long bytes = measured * size;
                Comparison.Print(
                    new
                    {
                        peerMeasurementSeconds = elapsed,
                        peerCpuCores = (process.TotalProcessorTime - cpuStart).TotalSeconds
                            / elapsed,
                        sendHwmBytes = socket.Options.SendHighWaterMark,
                        appliedHwmBytes = appliedHwm,
                        peerFramesReceived = measured,
                        peerFramesTotal = total,
                        peerBytesReceived = bytes,
                        peerFramesPerSecond = measured / elapsed,
                        peerBytesPerSecond = bytes / elapsed,
                        gc = Comparison.GcMode(),
                    }
                );
                return;
            }
            phase = "measured";
            cpuStart = process.TotalProcessorTime;
            measureStart = Stopwatch.GetTimestamp();
            appliedHwm = context.GetCoreHwmBudgetSnapshot().TotalAppliedHwmBytes;
            barrier = null;
        }
        throw new InvalidDataException("target receive ended before stop");

        void Acknowledge(RoutingId route, ReplyToken token)
        {
            using var reply = Message.From("OK");
            socket.Reply(route, token).Message(reply).Submit();
        }
    }
}
