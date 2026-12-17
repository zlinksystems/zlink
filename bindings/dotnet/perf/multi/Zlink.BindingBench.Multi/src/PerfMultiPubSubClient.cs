using System;
using System.Collections.Generic;
using System.Diagnostics;
using Systems.Zlink;
using static PerfRunner;

internal static class PerfMultiPubSubClient
{
    // PERF_MULTI_TEST_POLICY.md §5.1: Multi PUBSUB receive drain watchdog.
    internal const int DrainLimitSeconds = 60;
    private const ulong DrainQuietNs = 50_000_000;

    internal static int Run(PerfOptions options)
    {
        int size = Math.Max(1, options.Size);
        int rcvTimeoutMs = ResolveMultiRcvTimeoutMs(options);
        int readyTimeoutMs = ResolveMultiConnectReadyTimeoutMs(options);
        ulong monitorHwmBytes = ResolveMultiMonitorHwmBytes();
        int latencySampleCap = ResolveMultiLatencySampleCap(options);
        int clientCount = ResolveMultiClients(options);
        int durationSeconds = ResolveMultiDurationSeconds(options);
        int latencyDurationSeconds = ResolveMultiLatencyDurationSeconds(options);
        string endpoint = options.Endpoint;

        using var ctx = Zlink.CreateContext();
        using var pollManager = new PollManager();
        using var controlState = new RunnerControlState(size);
        ApplyMultiClientContextOptions(ctx, options);
        var clients = new List<ISocket>(clientCount);
        var monitors = new List<MonitorSocket>(clientCount);
        try
        {
            for (int i = 0; i < clientCount; i++)
            {
                var client = ctx.CreateSubSocket();
                ApplyMultiSocketOptions(client, options);
                ConfigureTlsClientIfNeeded(client, options.Transport);
                client.Options.ReceiveTimeout = TimeSpan.FromMilliseconds(rcvTimeoutMs);
                client.SetSubscription(string.Empty);
                var monitor = client.MonitorOpen(SocketEvent.ConnectionReady,
                    monitorHwmBytes);
                client.Connect(endpoint);
                clients.Add(client);
                monitors.Add(monitor);
            }

            List<ISocket> activeClients = WaitClientConnectReadyAll(
                pollManager, clients, monitors, readyTimeoutMs);
            if (activeClients.Count != clients.Count)
            {
                Console.Error.WriteLine("multi_client_error:no_ready_connections");
                return 2;
            }
            DisposeAllQuietly(monitors);
            monitors.Clear();

            RecalculateAutoHwm(ctx);
            if (clients.Count > 0)
                PrintAutoHwmSnapshot(clients[0], "endpoint",
                    options.Transport, size);

            WriteStdoutLine($"CLIENT_READY,{size}");

            if (!controlState.WaitForStart(readyTimeoutMs))
            {
                if (!controlState.StopRequested)
                    Console.Error.WriteLine("multi_client_error:no_start");
                return controlState.StopRequested ? 0 : 2;
            }

            var result = RunMultiPubSubClientLoop(pollManager, activeClients,
                size,
                latencySampleCap, durationSeconds, latencyDurationSeconds,
                controlState);
            if (result.measureCount <= 0)
                return 2;

            PrintResult(options.Pattern, options.Transport, size,
                result.throughput, result.latencyNs, result.latencyP95Ns,
                result.latencyP99Ns, result.latencyCount, result.invalidReason);
            if (result.invalidReason is null && result.latencyCount > 0)
                WriteStdoutLine(FormattableString.Invariant($"PUBSUB_LATENCY_DIAG,{size},latency_p50_ms,{result.latencyP50Ns / 1_000_000.0:F6}"));
            WriteStdoutLine($"PHASE_COMPLETE,{size},{result.pacedReceived}");
            WriteStdoutLine($"CLIENT_DONE,{size}");
            return 0;
        }
        finally
        {
            DisposeAllQuietly(monitors);
            DisposeAllQuietly(clients);
        }
    }

    private static (double throughput, double latencyNs, double latencyP95Ns,
        double latencyP99Ns, long measureCount,
        long latencyCount, long pacedReceived, string? invalidReason, double latencyP50Ns)
        RunMultiPubSubClientLoop(PollManager pollManager,
            List<ISocket> activeClients, int msgSize,
            int latencySampleCap, int durationSeconds,
            int latencyDurationSeconds, RunnerControlState controlState)
    {
        const uint expectedRunId = 1;
        var samples = new List<double>(latencySampleCap);
        long sampleSeen = 0;
        double sampleSum = 0.0;
        uint rng = LatencyReservoirSeed;
        var activeReceived = new long[activeClients.Count];
        var latencyReceived = new long[activeClients.Count];
        long measureCount = 0;
        bool phaseSucceeded = true;
        string? invalidReason = null;
        var receiveMasks = new PollEventFlags[activeClients.Count];
        Array.Fill(receiveMasks, PollEventFlags.PollIn);

        var messages = new TopicMessage[activeClients.Count];
        for (int i = 0; i < messages.Length; i++)
            messages[i] = new TopicMessage();
        try
        {
            for (int phaseIndex = 0; phaseIndex < 2; phaseIndex++)
            {
                bool paced = phaseIndex == 1;
                var stopped = new HashSet<int>(activeClients.Count);
                long startTicks = Stopwatch.GetTimestamp();
                long deadlineTicks = startTicks
                    + (long)(paced ? latencyDurationSeconds : durationSeconds) * Stopwatch.Frequency
                    + (paced ? (long)MultiSettleNs * Stopwatch.Frequency / 1_000_000_000L : 0);
                long drainDeadlineTicks = deadlineTicks
                    + DrainLimitSeconds * Stopwatch.Frequency;
                long lastPayloadTicks = startTicks;
                string donePhase = paced ? "PHASE_DONE,3" : "PHASE_DONE,1";
                bool drained = false;
                while (!controlState.StopRequested)
                {
                    long nowTicks = Stopwatch.GetTimestamp();
                    if (controlState.TryGetPhase(donePhase, out ulong doneNs)
                        && doneNs < EpochNsFromTimestamp(drainDeadlineTicks)
                        && (stopped.Count == activeClients.Count
                            || ((paced || nowTicks >= deadlineTicks)
                                && EpochNsFromTimestamp(Math.Min(nowTicks, drainDeadlineTicks))
                                    >= Math.Max(doneNs, EpochNsFromTimestamp(lastPayloadTicks))
                                        + DrainQuietNs)))
                    {
                        drained = true;
                        break;
                    }
                    if (nowTicks >= drainDeadlineTicks)
                        break;

                    int ready = PollSocketEvents(pollManager, activeClients,
                        receiveMasks, 10);
                    for (int offset = 0; offset < ready; offset++)
                    {
                        int i = ReadySocketIndexAt(pollManager, offset);
                        TopicMessage subscribed = messages[i];
                        for (int turn = 0; turn < MaxBurstPerSender && TrySubscribe(
                                 (ISubSocket)activeClients[i], subscribed,
                                 RecvFlags.DontWait); turn++)
                        {
                            long receivedAtTicks = Stopwatch.GetTimestamp();
                            if (receivedAtTicks >= drainDeadlineTicks)
                                break;
                            lastPayloadTicks = receivedAtTicks;
                            if (!paced && lastPayloadTicks >= deadlineTicks
                                && subscribed.FirstPart().Size != PerfMetricHeaderSize)
                                continue;
                            if (!PerfSocketIo.TryMeasurementPayload(
                                    subscribed.Parts, out Message payloadPart))
                                continue;
                            ReadOnlySpan<byte> body = payloadPart.AsReadOnlySpan();
                            if (!PerfRunner.TryDecodeMetricHeader(body,
                                    out PerfMetricHeader header)
                                || header.RunId != expectedRunId
                                || header.MsgSize != (uint)msgSize)
                                continue;
                            if (body.Length == PerfMetricHeaderSize
                                && header.Seq == 0 && header.SentTsNs == 0
                                && header.Phase == (uint)(paced
                                    ? PerfPhase.Latency : PerfPhase.Active))
                            {
                                stopped.Add(i);
                                continue;
                            }
                            if (body.Length != Math.Max(msgSize,
                                    PerfMetricHeaderSize))
                                continue;
                            if (!paced && header.Phase == (uint)PerfPhase.Active
                                && lastPayloadTicks < deadlineTicks)
                            {
                                activeReceived[i]++;
                                measureCount++;
                            }
                            if (paced && TryRecordPacedLatency(samples, ref sampleSeen,
                                    ref sampleSum, latencySampleCap, ref rng, header,
                                    EpochNsFromTimestamp(receivedAtTicks)))
                                latencyReceived[i]++;
                        }
                    }
                }
                if (!drained)
                {
                    if (paced && !controlState.StopRequested)
                    {
                        invalidReason = "paced_drain_timeout";
                        break;
                    }
                    if (!controlState.StopRequested)
                        Console.Error.WriteLine($"multi_client_error:pubsub_drain_timeout:{donePhase},stopped,{stopped.Count}/{activeClients.Count}");
                    phaseSucceeded = false;
                    break;
                }
                if (!paced)
                {
                    long smallest = Smallest(activeReceived);
                    if (smallest <= 0)
                    {
                        phaseSucceeded = false;
                        break;
                    }
                    WriteStdoutLine($"PHASE_DRAINED,{msgSize},{smallest}");
                }
            }
        }
        finally
        {
            foreach (TopicMessage message in messages)
                message.Dispose();
        }

        var latency = ComputeMultiLatencyStats(samples, sampleSeen, sampleSum);
        return (measureCount / (double)durationSeconds, latency.mean,
            latency.p95, latency.p99, phaseSucceeded ? measureCount : 0,
            sampleSeen, Smallest(latencyReceived), invalidReason, Percentile(samples, 0.50));

        static long Smallest(long[] counts)
        {
            long min = long.MaxValue;
            foreach (long count in counts)
                min = Math.Min(min, count);
            return min == long.MaxValue ? 0 : min;
        }

        static double Percentile(IReadOnlyList<double> sorted, double q)
        {
            if (sorted.Count == 0)
                return 0.0;
            double pos = (sorted.Count - 1) * q;
            int lo = (int)pos;
            int hi = Math.Min(lo + 1, sorted.Count - 1);
            return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
        }
    }

    internal static bool TryRecordPacedLatency(List<double> samples,
        ref long seen, ref double sum, int cap, ref uint rng, PerfMetricHeader header, ulong recvNs)
    {
        if (header.Phase != (uint)PerfPhase.Latency || header.SentTsNs == 0
            || recvNs < header.SentTsNs)
            return false;
        ReservoirSampleMulti(samples, recvNs - header.SentTsNs,
            ref seen, ref sum, cap, ref rng);
        return true;
    }

    private static bool TrySubscribe(ISubSocket socket, TopicMessage result,
        RecvFlags flags)
    {
        try
        {
            return socket.Subscribe(result, flags);
        }
        catch (ZlinkException ex) when (IsWouldBlock(ex.NativeErrno)
                                        || IsInterrupted(ex.NativeErrno))
        {
            return false;
        }
    }
}
