using System.Diagnostics.Metrics;

namespace Zlink.NetworkSync.Simulation;

internal static partial class NetworkSyncMetrics
{
    internal const string OversizeReliableInstrumentName = "zlink.network_sync.snapshots.oversize_reliable";

    internal static void RecordOversizeSnapshot() => OversizeSnapshots.Counter.Add(1);

    private static class OversizeSnapshots
    {
        internal static readonly Counter<long> Counter = Meter.CreateCounter<long>(
            OversizeReliableInstrumentName,
            "{snapshot}",
            "Periodic snapshots submitted reliably after UDP rejected their unreliable size.");
    }
}
