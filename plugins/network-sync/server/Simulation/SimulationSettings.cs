namespace Zlink.NetworkSync.Simulation;

internal sealed record SimulationSettings
{
    public int TickRate { get; init; } = 30;
    public int SnapshotRate { get; init; } = 20;
    public int MaxTicksPerWakeup { get; init; } = 4;
    public TimeSpan? WakeupBudget { get; init; }
    public TimeSpan MaxBacklog { get; init; } = TimeSpan.FromMilliseconds(500);
    internal NetworkSyncOverloadPolicy OverloadPolicy { get; init; } = NetworkSyncOverloadPolicy.Resync;
    public NetworkSyncLateActionPolicy LateActionPolicy { get; init; } = NetworkSyncLateActionPolicy.Drop;
    public int MaxInputBytes { get; init; } = 4096;
    public int MaxInputsPerSecond { get; init; } = 120;
    public int? MaxFutureTicks { get; init; }
    public int MaxHeldTicks { get; init; } = 5;

    internal void Validate(long timestampFrequency)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(TickRate);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((long)TickRate, timestampFrequency, nameof(TickRate));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SnapshotRate);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxTicksPerWakeup);
        if (WakeupBudget is { } budget && budget <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(WakeupBudget));
        if (MaxBacklog <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(MaxBacklog));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxInputBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxInputsPerSecond);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxFutureTicks ?? TickRate, nameof(MaxFutureTicks));
        ArgumentOutOfRangeException.ThrowIfNegative(MaxHeldTicks);
    }
}

/// <summary>Controls how a match handles a server tick backlog beyond its limit.</summary>
internal enum NetworkSyncOverloadPolicy
{
    Resync
}

/// <summary>Controls how the match handles one-time actions received after their target tick.</summary>
public enum NetworkSyncLateActionPolicy
{
    Drop,
    NextTick
}
