using System;
using System.Diagnostics;
using Systems.Zlink;
using static PerfRunner;

internal static class PerfMultiPubSubServer
{
    private const string Topic = "bench";

    internal static int Run(PerfOptions options)
    {
        int size = Math.Max(1, options.Size);
        int readyTimeoutMs = ResolveMultiConnectReadyTimeoutMs(options);
        int durationSeconds = ResolveMultiDurationSeconds(options);
        int latencyDurationSeconds = ResolveMultiLatencyDurationSeconds(options);
        string endpoint = MultiEndpointFor(options.Transport, "multi-pubsub",
            options);

        using var ctx = Zlink.CreateContext();
        using var controlState = new RunnerControlState(size);
        ApplyMultiServerContextOptions(ctx, options);
        using var server = ctx.CreatePubSocket();
        ApplyMultiSocketOptions(server, options);
        ConfigureTlsServerIfNeeded(server, options.Transport);
        server.Options.NoDrop = options.PubSubXpubNoDrop > 0;
        server.Options.Linger = TimeSpan.Zero;

        server.Bind(endpoint);
        endpoint = server.Options.LastEndpoint;
        WriteStdoutLine($"READY,{endpoint}");

        if (!controlState.WaitForStart(readyTimeoutMs))
        {
            if (!controlState.StopRequested)
                Console.Error.WriteLine("multi_server_error:no_start");
            return controlState.StopRequested ? 0 : 2;
        }
        ctx.RecalculateAutoHwm();
        PrintAutoHwmSnapshot(server, "server", options.Transport, size);

        const uint runId = 1;
        ulong seq = 1;
        var payload = new byte[Math.Max(size, PerfMetricHeaderSize)];
        Array.Fill(payload, (byte)'s');
        long activeSends = 0;

        if (!RunPublishPhase(server, payload,
                runId, size, ref seq, PerfPhase.Active, durationSeconds,
                controlState, ref activeSends)
            || !PublishStopToken(server, size, runId,
                PerfPhase.Active, controlState))
        {
            return 2;
        }

        int phaseWaitMs = PerfMultiPubSubClient.DrainLimitSeconds * 1000
            + readyTimeoutMs;
        WriteStdoutLine($"PHASE_DONE,{size},1");
        if (!controlState.WaitForPhase("PHASE_PACED", phaseWaitMs,
                out long activeReceived) || activeReceived <= 0)
        {
            if (!controlState.StopRequested)
                Console.Error.WriteLine($"multi_server_error:pubsub_no_paced_gate:active_sends,{activeSends}");
            return 2;
        }

        var schedule = new MultiPacedSchedule(
            MultiTargetRate(activeReceived, durationSeconds));
        ulong catchupDeadlineNs = schedule.EpochNs
            + (ulong)latencyDurationSeconds * 1_000_000_000UL;
        ulong phaseDeadlineNs = catchupDeadlineNs
            + (ulong)latencyDurationSeconds * 1_000_000_000UL;
        ulong caughtUpNs = 0;
        while (!controlState.StopRequested && EpochNs() < phaseDeadlineNs)
        {
            ulong nowNs = EpochNs();
            if (caughtUpNs == 0
                && controlState.TryGetPhase("PHASE_CATCHUP",
                    out ulong receiptNs)
                && receiptNs <= catchupDeadlineNs)
                caughtUpNs = receiptNs;
            ulong endNs = caughtUpNs != 0
                ? caughtUpNs + (ulong)latencyDurationSeconds
                    * 1_000_000_000UL : phaseDeadlineNs;
            if (nowNs >= endNs)
                break;
            if (!schedule.Due(nowNs))
            {
                int waitMs = schedule.WaitMilliseconds(nowNs, endNs);
                if (waitMs > 0)
                    schedule.Sleep(waitMs);
                continue;
            }
            StampMetricHeader(payload, runId,
                caughtUpNs != 0 && nowNs >= caughtUpNs
                    ? PerfPhase.Latency : PerfPhase.Warmup,
                size, seq++, nowNs);
            if (!PublishMeasurement(server, payload, controlState))
                return 2;
            schedule.Accepted(EpochNs());
        }
        if (!PublishStopToken(server, size, runId,
                PerfPhase.Latency, controlState))
            return 2;
        WriteStdoutLine($"PHASE_DONE,{size},3");
        if (!controlState.WaitForPhase("PHASE_COMPLETE",
                phaseWaitMs + latencyDurationSeconds * 1000,
                out long pacedReceived))
            return 2;
        PrintMultiBenchDiag("PUBSUB", size, activeSends, durationSeconds,
            schedule, activeReceived,
            pacedReceived / (double)latencyDurationSeconds,
            caughtUpNs != 0,
            caughtUpNs != 0
                ? (caughtUpNs - schedule.EpochNs) / 1_000_000_000.0
                : -1.0);
        return 0;
    }

    private static bool PublishMeasurement(IPubSocket server, byte[] payload,
        RunnerControlState control)
    {
        while (!control.StopRequested)
        {
            using Message message = Message.From(payload);
            using Message? tail = PerfSocketIo.MeasurementPartCount == 2
                ? Message.Allocate(0) : null;
            var submit = server.TryPublish(Topic).Message(message);
            if (tail != null)
                submit = submit.Message(tail);
            if (submit.Submit())
                return true;

            // Retry the same stamped record only after writable readiness.
            using var poller = Zlink.CreatePoller();
            poller.Add(server, PollEventFlags.PollOut, 0);
            var events = new PollEvent[1];
            while (!control.StopRequested)
            {
                if (poller.Wait(events, TimeSpan.FromMilliseconds(200)) > 0
                    && (events[0].Revents & PollEventFlags.PollOut) != 0)
                    break;
            }
        }
        return false;
    }

    private static bool PublishStopToken(IPubSocket server, int size,
        uint runId, PerfPhase phase,
        RunnerControlState controlState)
    {
        // Match the C stop-token submit limits.
        server.Options.SendTimeout = TimeSpan.FromSeconds(2);
        for (int attempt = 0; attempt < 5 && !controlState.StopRequested; attempt++)
        {
            try
            {
                using Message message = Message.Allocate(
                    PerfMetricHeaderSize);
                StampMetricHeader(message.AsSpan(), runId, phase,
                    size, 0, 0);
                using Message? tail = PerfSocketIo.MeasurementPartCount == 2
                    ? Message.Allocate(0) : null;
                var submit = server.Publish(Topic).Message(message);
                if (tail != null)
                    submit = submit.Message(tail);
                submit.Flags(SendFlags.None).Submit();
                return true;
            }
            catch (ZlinkException ex) when (
                PerfShared.IsTransientBackpressure(ex.NativeErrno))
            {
            }
        }

        return false;
    }

    private static bool RunPublishPhase(IPubSocket server, byte[] payload,
        uint runId, int size,
        ref ulong seq, PerfPhase phase, int durationSeconds,
        RunnerControlState controlState, ref long sendCount)
    {
        long deadlineTicks = Stopwatch.GetTimestamp()
            + (long)Math.Max(1, durationSeconds) * Stopwatch.Frequency;
        while (!controlState.StopRequested
               && Stopwatch.GetTimestamp() < deadlineTicks)
        {
            StampMetricHeader(payload, runId, phase, size, seq++,
                EpochNs());
            if (!PublishMeasurement(server, payload, controlState))
                return false;
            if (Stopwatch.GetTimestamp() < deadlineTicks)
                sendCount++;
        }

        return true;
    }

}
