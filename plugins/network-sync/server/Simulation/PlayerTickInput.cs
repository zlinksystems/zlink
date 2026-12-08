namespace Zlink.NetworkSync.Simulation;

internal readonly record struct SimulationAction<TAction>(
    ulong Id, TAction Payload, NetworkSyncActionValidation? ViewValidation = null);

/// <summary>Where a tick's input came from (05 spec section 3).</summary>
internal enum TickInputSource
{
    Received,
    Held,
    Missing
}

internal readonly record struct PlayerTickInput<TInput, TAction>(
    string ActorId,
    TInput Input,
    ReadOnlyMemory<SimulationAction<TAction>> Actions,
    long? LastAppliedInputTick,
    TickInputSource Source)
{
    public bool UsedFallbackInput => Source != TickInputSource.Received;
}
