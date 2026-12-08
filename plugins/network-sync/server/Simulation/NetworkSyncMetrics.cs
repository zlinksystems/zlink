using System.Diagnostics.Metrics;

namespace Zlink.NetworkSync.Simulation;

internal static class NetworkSyncMetrics
{
    internal const string LateDroppedActionsInstrumentName = "zlink.network_sync.actions.late_dropped";

    private static readonly Meter Meter = new(
        "zlink.network_sync",
        typeof(NetworkSyncMetrics).Assembly.GetName().Version?.ToString());

    private static readonly Counter<long> LateDroppedActions = Meter.CreateCounter<long>(
        LateDroppedActionsInstrumentName,
        "{action}",
        "One-shot actions dropped because their input arrived after the target tick (LateActionPolicy.Drop).");

    internal static void RecordLateDroppedActions(long count) => LateDroppedActions.Add(count);
}
