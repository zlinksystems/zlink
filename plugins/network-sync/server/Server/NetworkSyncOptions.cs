using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

/// <summary>What a rejected action view time does (07 spec).</summary>
public enum NetworkSyncRewindFailurePolicy
{
    Reject,
    Current,
    Clamp
}

/// <summary>Match options a game sets by overriding <c>NetworkSyncSpot.Options</c> (11 spec section 3).</summary>
public sealed record NetworkSyncOptions
{
    internal const string JsonCodec = "application/json";

    public int SnapshotFragments { get; init; } = 4;
    public int TickRate { get; init; } = 30;
    public int SnapshotRate { get; init; } = 20;
    public TimeSpan InputHold { get; init; } = TimeSpan.FromMilliseconds(150);
    public NetworkSyncLateActionPolicy LateAction { get; init; } = NetworkSyncLateActionPolicy.Drop;
    public NetworkSyncRewindFailurePolicy RewindFailure { get; init; } = NetworkSyncRewindFailurePolicy.Current;
    public string Codec { get; init; } = JsonCodec;

    /// <summary>The tick count an input is held: <c>ceil(InputHold / tick length)</c>.</summary>
    internal static int HeldTicks(TimeSpan inputHold, int tickRate)
    {
        var ticks = ((Int128)inputHold.Ticks * tickRate + TimeSpan.TicksPerSecond - 1) / TimeSpan.TicksPerSecond;
        return ticks > int.MaxValue ? int.MaxValue : (int)ticks;
    }

    internal NetworkSyncPayloadCodec Validate(long timestampFrequency)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SnapshotFragments);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(SnapshotFragments, byte.MaxValue);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(TickRate);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(TickRate, 1_000_000);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((long)TickRate, timestampFrequency, nameof(TickRate));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SnapshotRate);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(SnapshotRate, TickRate);
        ArgumentOutOfRangeException.ThrowIfLessThan(InputHold, TimeSpan.Zero);
        if (!Enum.IsDefined(LateAction))
            throw new ArgumentOutOfRangeException(nameof(LateAction));
        if (!Enum.IsDefined(RewindFailure))
            throw new ArgumentOutOfRangeException(nameof(RewindFailure));
        return NetworkSyncPayloadCodec.Resolve(Codec);
    }
}
