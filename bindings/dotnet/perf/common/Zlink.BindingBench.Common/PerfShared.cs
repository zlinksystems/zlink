using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using Systems.Zlink;

public static class PerfShared
{
    public const int ErrnoEintr = 4;
    public const int ErrnoEagain = 11;
    public const int ErrnoEintrWin = 10004;
    public const int ErrnoEagainAlt = 35;
    public const int ErrnoEagainWin = 10035;
    public const int ErrnoEtimedout = 110;
    public const int ErrnoEtimedoutAlt = 60;
    public const int ErrnoEtimedoutWin = 10060;
    public const uint PerfMetricMagic = 0x5A4C_4E4Bu;
    public const int PerfMetricHeaderSize = 29;
    private static int _nextPort = InitializePortSeed();
    private static readonly long StopwatchFrequency = Stopwatch.Frequency;

    public static long TimestampNs()
    {
        return MonotonicNsFromTimestamp(Stopwatch.GetTimestamp());
    }

    // PERF_POLICY.md 1.1: elapsed time, deadlines, timeouts and the metric
    // header `sent_ts_ns` all come from one monotonic clock. `Stopwatch` is
    // the .NET monotonic time source; on Unix it reads CLOCK_MONOTONIC
    // (Frequency == 1e9), whose epoch is boot time, so the value is shared by
    // every perf process on the host and a client stamp stays comparable
    // against a server clock. No wall-clock (`DateTime.UtcNow`) anchor is
    // applied. This mirrors the C reference
    // (`bindings/c/perf/multi/common/perf_multi_metric_header.hpp` now_ns,
    // std::chrono::steady_clock).
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ulong EpochNs()
    {
        return EpochNsFromTimestamp(Stopwatch.GetTimestamp());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ulong EpochNsFromTimestamp(long timestamp)
    {
        return (ulong)MonotonicNsFromTimestamp(timestamp);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long MonotonicNsFromTimestamp(long timestamp)
    {
        long frequency = StopwatchFrequency;
        if (frequency == 1_000_000_000L)
            return timestamp;
        long whole = timestamp / frequency;
        long remainder = timestamp - (whole * frequency);
        return (whole * 1_000_000_000L)
            + ((remainder * 1_000_000_000L) / frequency);
    }

    public static long DeadlineTicksFromMilliseconds(int milliseconds)
    {
        long boundedMs = Math.Max(1, milliseconds);
        long deltaTicks = (boundedMs * Stopwatch.Frequency) / 1000;
        if (deltaTicks <= 0)
            deltaTicks = 1;
        return Stopwatch.GetTimestamp() + deltaTicks;
    }

    public static long DeadlineTicksFromSeconds(int seconds)
    {
        int boundedSeconds = Math.Max(1, seconds);
        return Stopwatch.GetTimestamp()
            + ((long)boundedSeconds * Stopwatch.Frequency);
    }

    public static double ElapsedSecondsFromTicks(long startTicks, long endTicks)
    {
        long deltaTicks = Math.Max(0, endTicks - startTicks);
        return deltaTicks / (double)Stopwatch.Frequency;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void ReservoirSample(List<double> samples, double value,
        ref long seenCount, int cap, ref uint rngState)
    {
        if (cap == 0)
        {
            seenCount++;
            if (samples.Count == 0)
                samples.Add(value);
            else
                samples[0] += (value - samples[0]) / seenCount;
            return;
        }
        // The cap-zero boundary retains only the exact running mean, so its
        // p95/p99 naturally equal mean like the C reservoir.
        _ = rngState;
        samples.Add(value);
        seenCount++;
    }

    public static (double mean, double p95, double p99) ComputeLatencyStats(
        List<double> samples)
    {
        if (samples.Count == 0)
            return (0.0, 0.0, 0.0);

        double sum = 0.0;
        for (int i = 0; i < samples.Count; i++)
            sum += samples[i];

        samples.Sort();
        return (sum / samples.Count, PercentileFromSorted(samples, 0.95),
            PercentileFromSorted(samples, 0.99));
    }

    private static double PercentileFromSorted(IReadOnlyList<double> sorted,
        double q)
    {
        if (sorted.Count == 0)
            return 0.0;
        if (q <= 0.0)
            return sorted[0];
        if (q >= 1.0)
            return sorted[^1];

        double pos = (sorted.Count - 1) * q;
        int lo = (int)pos;
        int hi = lo + 1 < sorted.Count ? lo + 1 : lo;
        double frac = pos - lo;
        return sorted[lo] + (sorted[hi] - sorted[lo]) * frac;
    }

    public static string EndpointFor(string transport, string name)
    {
        if (transport == "inproc")
            return $"inproc://bench-{name}-{Guid.NewGuid()}";

        if (transport == "ipc")
        {
            string path = $"/tmp/zlink-bench-{name}-{Guid.NewGuid():N}.sock";
            TryDeleteFile(path);
            AppDomain.CurrentDomain.ProcessExit += (_, _) => TryDeleteFile(path);
            return $"ipc://{path}";
        }

        return $"{transport}://127.0.0.1:*";
    }

    private static double NsToMs(double latencyNs)
    {
        return latencyNs / 1_000_000.0;
    }

    public static void PrintResult(string pattern, string transport, int size,
        double throughput, double latencyNs, double latencyP95Ns,
        double latencyP99Ns, double bandwidthMultiplier, bool fixedFormat)
    {
        double bandwidth = (throughput * size * bandwidthMultiplier) / 1_000_000.0;
        WriteMetric("throughput", throughput);
        WriteMetric("bandwidth", bandwidth);
        WriteMetric("latency", NsToMs(latencyNs));
        WriteMetric("latency_p95", NsToMs(latencyP95Ns));
        WriteMetric("latency_p99", NsToMs(latencyP99Ns));
        return;

        void WriteMetric(string metric, double value)
        {
            _ = fixedFormat;
            string formatted = value.ToString(
                metric.StartsWith("latency", StringComparison.Ordinal) ? "F6" : "F3",
                CultureInfo.InvariantCulture);
            WriteStdoutLine(
                $"RESULT,dotnet,{pattern},{transport},{size},{metric},{formatted}");
        }
    }

    public static int PrintUnsupported(string pattern, string transport,
        int size, string reason)
    {
        _ = size;
        _ = reason;
        WriteStdoutLine($"UNSUPPORTED,dotnet,{pattern},{transport}");
        return 0;
    }

    public static void WriteStdoutLine(string line)
    {
        Console.WriteLine(line);
        Console.Out.Flush();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool StampMetricHeader(Span<byte> payload, uint runId,
        uint phase, int msgSize, ulong seq, ulong sentTsNs)
    {
        if (payload.Length < PerfMetricHeaderSize)
            return false;

        ref byte head = ref MemoryMarshal.GetReference(payload);
        Unsafe.WriteUnaligned(ref head, PerfMetricMagic);
        Unsafe.WriteUnaligned(ref Unsafe.Add(ref head, 4), runId);
        Unsafe.Add(ref head, 8) = checked((byte)phase);
        Unsafe.WriteUnaligned(ref Unsafe.Add(ref head, 9),
            (uint)Math.Max(0, msgSize));
        Unsafe.WriteUnaligned(ref Unsafe.Add(ref head, 13), seq);
        Unsafe.WriteUnaligned(ref Unsafe.Add(ref head, 21),
            checked((long)sentTsNs));
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryDecodeMetricHeader(ReadOnlySpan<byte> payload,
        out PerfMetricHeader header)
    {
        header = default;
        if (payload.Length < PerfMetricHeaderSize)
            return false;

        ref byte head = ref MemoryMarshal.GetReference(payload);
        uint magic = Unsafe.ReadUnaligned<uint>(ref head);
        uint runId = Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref head, 4));
        uint phase = Unsafe.Add(ref head, 8);
        uint msgSize = Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref head, 9));
        ulong seq = Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref head, 13));
        long sentTsNs = Unsafe.ReadUnaligned<long>(ref Unsafe.Add(ref head, 21));
        if (magic != PerfMetricMagic || sentTsNs < 0)
            return false;

        header = new PerfMetricHeader(magic, runId, phase, msgSize, seq,
            (ulong)sentTsNs);
        return true;
    }

    public static bool IsWouldBlock(int errno)
    {
        return errno == ErrnoEagain
            || errno == ErrnoEagainAlt
            || errno == ErrnoEagainWin;
    }

    public static bool IsInterrupted(int errno)
    {
        return errno == ErrnoEintr || errno == ErrnoEintrWin;
    }

    public static bool IsTimedOut(int errno)
    {
        return errno == ErrnoEtimedout
            || errno == ErrnoEtimedoutAlt
            || errno == ErrnoEtimedoutWin;
    }

    public static bool IsTransientBackpressure(int errno)
    {
        return IsInterrupted(errno) || IsWouldBlock(errno) || IsTimedOut(errno);
    }

    public static bool IsTransientNetworkError(int errno)
    {
        return errno == 51
            || errno == 57
            || errno == 61
            || errno == 65
            || errno == 107
            || errno == 111
            || errno == 113
            || errno == 10051
            || errno == 10057
            || errno == 10061
            || errno == 10065;
    }

    public static void TryDisposeQuietly(IDisposable? disposable)
    {
        if (disposable == null)
            return;

        try
        {
            disposable.Dispose();
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[perf-shared] dispose failed: {ex.Message}");
        }
    }

    public static string NormalizePattern(string pattern)
    {
        return (pattern ?? string.Empty).Trim().ToUpperInvariant();
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
                File.Delete(path);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[perf-shared] delete file failed: {ex.Message}");
        }
    }

    private static int InitializePortSeed()
    {
        return Random.Shared.Next(20000, 40001);
    }

    private static int GetPort()
    {
        while (true)
        {
            int next = Interlocked.Increment(ref _nextPort);
            if (next <= 59999)
                return next;

            int reset = InitializePortSeed();
            Interlocked.CompareExchange(ref _nextPort, reset, next);
        }
    }

}

public readonly struct PerfMetricHeader
{
    public PerfMetricHeader(uint magic, uint runId, uint phase, uint msgSize,
        ulong seq, ulong sentTsNs)
    {
        Magic = magic;
        RunId = runId;
        Phase = phase;
        MsgSize = msgSize;
        Seq = seq;
        SentTsNs = sentTsNs;
    }

    public uint Magic { get; }
    public uint RunId { get; }
    public uint Phase { get; }
    public uint MsgSize { get; }
    public ulong Seq { get; }
    public ulong SentTsNs { get; }
}
