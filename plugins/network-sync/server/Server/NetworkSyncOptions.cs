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

    // Names, not a lookup in the Framework codec registry: the wire supports only JSON today (11 spec section 10).
    // Replace this list with a registry lookup when a second codec is supported and delete the NotSupported check.
    private static readonly string[] FrameworkCodecs = [JsonCodec, "application/x-protobuf", "application/x-msgpack"];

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

    internal void Validate(long timestampFrequency)
    {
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
        ValidateCodec(Codec);
    }

    private static void ValidateCodec(string? codec)
    {
        if (string.IsNullOrWhiteSpace(codec)
            || !FrameworkCodecs.Contains(codec, StringComparer.OrdinalIgnoreCase))
            throw new ArgumentException($"Codec '{codec}' is not a registered Framework codec content type.", nameof(Codec));
        if (!string.Equals(codec, JsonCodec, StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException(
                $"Codec '{codec}' is not supported by network sync wire v1 yet; only {JsonCodec} is (11 spec section 10).");
    }
}
