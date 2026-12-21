using System.Globalization;
using System.Numerics;

namespace ZLink.Framework.Perf;

public sealed record HistogramSnapshot(string unit, string ticksUnit, double[] bounds, string[] counts,
    string overflow, string count, string sumNs, string? maxNs, string percentileMethod);

public sealed class Histogram
{
    public static readonly double[] Bounds = PerfJson.Read<double[]>(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "histogram-bounds.json")));
    private static readonly long[] BoundsNs = Bounds.Select(value => checked((long)(value * 1_000_000))).ToArray();
    private readonly ulong[] counts = new ulong[Bounds.Length];
    private ulong count, overflow, max;
    private UInt128 sum;
    public void Record(long elapsedNs)
    {
        if (elapsedNs < 0) throw new ArgumentOutOfRangeException(nameof(elapsedNs));
        checked
        {
            count++;
            // Buckets are [0, b[0]] then (b[i-1], b[i]]; most comparison calls land in bucket 0.
            if (BoundsNs.Length > 0 && elapsedNs <= BoundsNs[0])
                counts[0]++;
            else
            {
                var found = Array.BinarySearch(
                    BoundsNs,
                    BoundsNs.Length > 0 ? 1 : 0,
                    BoundsNs.Length > 0 ? BoundsNs.Length - 1 : 0,
                    elapsedNs
                );
                var bucket = found >= 0 ? found : ~found;
                if (bucket == BoundsNs.Length) overflow++; else counts[bucket]++;
            }
        }
        sum += (ulong)elapsedNs;
        max = Math.Max(max, (ulong)elapsedNs);
    }
    internal void Merge(Histogram other)
    {
        checked
        {
            count += other.count;
            overflow += other.overflow;
            for (var i = 0; i < counts.Length; i++)
                counts[i] += other.counts[i];
        }
        sum += other.sum;
        max = Math.Max(max, other.max);
    }

    public HistogramSnapshot Snapshot() => new("ms", "ns", Bounds.ToArray(), counts.Select(DecimalText.Of).ToArray(),
        DecimalText.Of(overflow), DecimalText.Of(count), sum.ToString(CultureInfo.InvariantCulture),
        count == 0 ? null : DecimalText.Of(max), "nearest-rank-bucket-upper-bound-capped-by-max");
    public void Export(string histogramKey, string metricPrefix, Dictionary<string, object?> metrics,
        Dictionary<string, object?> histograms, Dictionary<string, NullReason> reasons)
    {
        histograms[histogramKey] = Snapshot();
        foreach (var name in new[] { "meanMs", "p50Ms", "p95Ms", "p99Ms", "maxMs" })
        {
            var key = metricPrefix + "." + name;
            double? value = count == 0 ? null : name switch
            {
                "meanMs" => (double)sum / count / 1_000_000,
                "maxMs" => max / 1_000_000.0,
                _ => Percentile(int.Parse(name.AsSpan(1, 2), CultureInfo.InvariantCulture))
            };
            metrics[key] = value;
            if (value is null) reasons["/metrics/" + key] = count == 0
                ? new("NO_SAMPLES", "No successful samples in this cohort and window.")
                : new("HISTOGRAM_OVERFLOW", "Nearest rank is above the final bucket.", lowerBoundMs: Bounds[^1]);
        }
        if (count == 0) reasons["/histograms/" + histogramKey + "/maxNs"] =
            new("NO_SAMPLES", "No successful samples in this cohort and window.");
    }
    private double? Percentile(int percentile)
    {
        var rank = ((BigInteger)percentile * count + 99) / 100;
        BigInteger cumulative = 0;
        for (var i = 0; i < counts.Length; i++)
        {
            cumulative += counts[i];
            if (cumulative >= rank) return Math.Min(Bounds[i], max / 1_000_000.0);
        }
        return null;
    }
}
