using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Systems.Zlink;
using static PerfRunner;

internal static class PerfMultiDealerDealerServer
{
    internal static int Run(PerfOptions options)
    {
        int size = Math.Max(1, options.Size);
        int readyTimeoutMs = ResolveMultiConnectReadyTimeoutMs(options);
        ulong monitorHwmBytes = ResolveMultiMonitorHwmBytes();
        int clientCount = ResolveMultiClients(options);
        int durationSeconds = ResolveMultiDurationSeconds(options);
        int latencyDurationSeconds = ResolveMultiLatencyDurationSeconds(options);
        int latencySampleCap = ResolveMultiLatencySampleCap(options);
        string endpoint = MultiEndpointFor(options.Transport,
            "multi-dealer-dealer", options);

        using var ctx = Zlink.CreateContext();
        using var pollManager = new PollManager();
        using var controlState = new RunnerControlState(size);
        ApplyMultiServerContextOptions(ctx, options);
        using var server = ctx.CreateDealerSocket();
        ApplyMultiSocketOptions(server, options);
        ConfigureTlsServerIfNeeded(server, options.Transport);
        using var monitor = server.MonitorOpen(SocketEvent.ConnectionReady,
            monitorHwmBytes);

        server.Bind(endpoint);
        endpoint = server.Options.LastEndpoint;
        WriteStdoutLine($"READY,{endpoint}");

        if (!WaitConnectReadyCount(monitor, clientCount, readyTimeoutMs))
            return 2;

        RecalculateAutoHwm(ctx);
        PrintAutoHwmSnapshot(server, "server", options.Transport, size);

        if (!controlState.WaitForStart(readyTimeoutMs))
        {
            if (!controlState.StopRequested)
                Console.Error.WriteLine("multi_server_error:no_start");
            return controlState.StopRequested ? 0 : 2;
        }

        var result = RunReceivePhase(server, size, latencySampleCap,
            durationSeconds, latencyDurationSeconds, clientCount,
            controlState);
        if (result.measureCount <= 0 || result.latencyCount <= 0)
            return 2;

        PrintResult(options.Pattern, options.Transport, size, result.throughput,
            result.latencyNs, result.latencyP95Ns, result.latencyP99Ns);
        WriteStdoutLine($"PHASE_COMPLETE,{size},{result.pacedReceived}");
        return 0;
    }

    private static (double throughput, double latencyNs, double latencyP95Ns,
        double latencyP99Ns, long measureCount, long latencyCount,
        long pacedReceived)
        RunReceivePhase(IDealerSocket server, int msgSize,
            int latencySampleCap, int durationSeconds,
            int latencyDurationSeconds, int clientCount,
            RunnerControlState controlState)
    {
        const uint expectedRunId = 1;
        var latSamples = new LatencySampleBuffer(latencySampleCap);
        long measureCount = 0;
        using var received = Received.Create();

        if (!ReceiveActiveWindow(server, received, msgSize,
                expectedRunId, PerfPhase.Active, latSamples, ref measureCount,
                durationSeconds, clientCount, controlState))
        {
            return (0.0, 0.0, 0.0, 0.0, 0, 0, 0);
        }

        double configuredSeconds = Math.Max(1.0, durationSeconds);
        double throughput = measureCount / configuredSeconds;
        WriteStdoutLine($"PHASE_DRAINED,{msgSize},{measureCount}");
        long pacedReceived = 0;
        if (!ReceiveActiveWindow(server, received, msgSize,
                expectedRunId, PerfPhase.Latency, latSamples,
                ref pacedReceived, latencyDurationSeconds + MultiSettleNs / 1_000_000_000.0,
                clientCount, controlState))
            return (0.0, 0.0, 0.0, 0.0, 0, 0, 0);

        var latency = latSamples.ComputeStats();
        double latencyNs = latency.mean;
        double latencyP95Ns = Math.Max(latency.p95, latencyNs);
        double latencyP99Ns = Math.Max(latency.p99, latencyP95Ns);

        return (throughput, latencyNs, latencyP95Ns, latencyP99Ns,
            measureCount, latSamples.Count, pacedReceived);
    }

    private static bool ReceiveActiveWindow(IDealerSocket server, Received received, int msgSize,
        uint expectedRunId, PerfPhase expectedPhase,
        LatencySampleBuffer latSamples, ref long messageCount,
        double durationSeconds, int expectedStopCount,
        RunnerControlState controlState)
    {
        using var poller = Zlink.CreatePoller();
        poller.Add(server, PollEventFlags.PollIn, 0);
        using var drainTimer = Zlink.CreateTimer();
        poller.Add(drainTimer, 1);
        var events = new PollEvent[2];
        long start = Stopwatch.GetTimestamp();
        long deadline = start + (long)(durationSeconds * Stopwatch.Frequency);
        double drainSeconds = msgSize >= 65536
            ? Math.Max(10.0, durationSeconds * 2.0)
            : Math.Max(2.0, durationSeconds);
        long drainDeadline = deadline + (long)(drainSeconds * Stopwatch.Frequency);
        latSamples.PacedSampleStartNs = EpochNsFromTimestamp(start) + MultiSettleNs;
        drainTimer.Start(TimeSpan.FromSeconds(durationSeconds + drainSeconds), 1);
        int stops = 0;
        bool readable = false;
        while (!controlState.StopRequested)
        {
            if (!readable)
            {
                int ready = poller.Wait(events, Timeout.InfiniteTimeSpan);
                for (int i = 0; i < ready; i++)
                {
                    if (events[i].Slot == 1)
                        return false;
                    readable |= (events[i].Revents & PollEventFlags.PollIn) != 0;
                }
                if (!readable)
                    continue;
            }
            long now = Stopwatch.GetTimestamp();
            if (now >= drainDeadline)
                break;
            if (!server.Recv(received, RecvFlags.DontWait))
            {
                readable = false;
                continue;
            }

            if (ProcessReceived(received, msgSize, expectedRunId, expectedPhase,
                    latSamples, ref messageCount, now < deadline)
                && ++stops == expectedStopCount)
                return true;
        }
        return false;
    }

    private static bool ProcessReceived(Received received, int msgSize, uint expectedRunId,
        PerfPhase expectedPhase, LatencySampleBuffer latSamples,
        ref long messageCount, bool collectMetrics)
    {
        if (received.Parts.Count == 1
            && IsStopTokenPayload(received.FirstPart().AsReadOnlySpan()))
            return true;

        if (!PerfSocketIo.TryMeasurementPayload(received.Parts,
                out Message payloadPart))
            throw new InvalidOperationException("Invalid DEALER_DEALER multipart message.");
        ReadOnlySpan<byte> body = payloadPart.AsReadOnlySpan();

        bool matched = TryDecodeActiveHeader(body, msgSize,
            expectedRunId, expectedPhase, out ulong sentTsNs);
        bool warmup = expectedPhase == PerfPhase.Latency
            && TryDecodeActiveHeader(body, msgSize, expectedRunId,
                PerfPhase.Warmup, out _);
        if (!matched && !warmup)
            return false;

        if (!collectMetrics && expectedPhase != PerfPhase.Latency)
            return false;

        ulong nowNs = EpochNs();
        if (collectMetrics && (expectedPhase == PerfPhase.Active
            || nowNs >= latSamples.PacedSampleStartNs))
            messageCount++;
        if (matched && expectedPhase == PerfPhase.Latency
            && sentTsNs > 0)
        {
            if (nowNs >= sentTsNs)
                latSamples.Add(nowNs - sentTsNs);
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryDecodeActiveHeader(ReadOnlySpan<byte> payload,
        int expectedMsgSize, uint expectedRunId, PerfPhase expectedPhase,
        out ulong sentTsNs)
    {
        sentTsNs = 0;
        if (payload.Length != Math.Max(expectedMsgSize,
                PerfMetricHeaderSize))
            return false;

        ref byte head = ref MemoryMarshal.GetReference(payload);
        if (Unsafe.ReadUnaligned<uint>(ref head) != PerfShared.PerfMetricMagic)
            return false;
        if (Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref head, 4))
            != expectedRunId)
            return false;
        if (Unsafe.Add(ref head, 8) != (byte)expectedPhase)
            return false;
        if (Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref head, 9))
            != (uint)expectedMsgSize)
            return false;

        sentTsNs = (ulong)Unsafe.ReadUnaligned<long>(
            ref Unsafe.Add(ref head, 21));
        return true;
    }

    private sealed class LatencySampleBuffer
    {
        private double[] _samples;
        private readonly int _sampleCap;
        private int _sampleCount;
        private ulong _samplesSeen;
        private double _sum;
        private uint _rng = LatencyReservoirSeed;
        internal ulong PacedSampleStartNs;

        internal LatencySampleBuffer(int sampleCap)
        {
            _sampleCap = Math.Max(0, sampleCap);
            _samples = new double[_sampleCap];
        }

        internal long Count => (long)_samplesSeen;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Add(double value)
        {
            double sample = value >= 0.0 ? value : 0.0;
            _sum += sample;
            _samplesSeen++;
            if (_sampleCap == 0)
                return;
            if (_sampleCount < _sampleCap)
            {
                _samples[_sampleCount++] = sample;
                return;
            }
            ulong slot = NextLatencyReservoirSlot(ref _rng, _samplesSeen);
            if (slot < (ulong)_sampleCount)
                _samples[(int)slot] = sample;
        }

        internal (double mean, double p95, double p99) ComputeStats()
        {
            if (_samplesSeen == 0)
                return (0.0, 0.0, 0.0);

            double mean = _sum / _samplesSeen;
            if (_sampleCount == 0)
                return (mean, mean, mean);
            Array.Sort(_samples, 0, _sampleCount);
            return (mean, PercentileFromSorted(0.95),
                PercentileFromSorted(0.99));
        }

        private double PercentileFromSorted(double q)
        {
            if (_sampleCount == 0)
                return 0.0;
            if (q <= 0.0)
                return _samples[0];
            if (q >= 1.0)
                return _samples[_sampleCount - 1];

            double pos = (_sampleCount - 1) * q;
            int lo = (int)pos;
            int hi = lo + 1 < _sampleCount ? lo + 1 : lo;
            double frac = pos - lo;
            return _samples[lo] + (_samples[hi] - _samples[lo]) * frac;
        }
    }
}
