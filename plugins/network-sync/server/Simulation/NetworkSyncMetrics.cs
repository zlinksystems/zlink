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

    private static readonly Counter<long> OversizedObjects = Meter.CreateCounter<long>(
        "zlink.network_sync.objects.too_large", "{object}",
        "Objects whose individual records exceeded the Core unreliable message size.");

    internal static void RecordOversizedObject() => OversizedObjects.Add(1);

    internal static void RecordLateDroppedActions(long count) => LateDroppedActions.Add(count);
}
