using System.Diagnostics.Metrics;

namespace Zlink.NetworkSync.Simulation;

internal static class NetworkSyncMetrics
{
    internal const string LateDroppedActionsInstrumentName = "zlink.network_sync.actions.late_dropped";

    private static readonly Meter Meter = new(
        "zlink.network_sync",
        typeof(NetworkSyncMetrics).Assembly.GetName().Version?.ToString());

    private static readonly Counter<long> OversizeSnapshots = Meter.CreateCounter<long>(
        "zlink.network_sync.snapshots.oversize_reliable",
        "{snapshot}",
        "Periodic snapshots sent reliably after exceeding the UDP unreliable body limit.");

    internal static void RecordOversizeSnapshot() => OversizeSnapshots.Add(1);

    private static readonly Counter<long> LateDroppedActions = Meter.CreateCounter<long>(
        LateDroppedActionsInstrumentName,
        "{action}",
        "One-shot actions dropped after the target tick (LateActionPolicy.Drop).");

    internal static void RecordLateDroppedActions(long count) => LateDroppedActions.Add(count);
}
