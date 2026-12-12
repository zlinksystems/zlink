namespace Zlink.NetworkSync.Simulation;

internal readonly record struct InputFeedback(InputDisposition Disposition, TimeSpan? ArrivalMargin = null);

internal enum InputDisposition
{
    Accepted,
    WrongMatch,
    WrongEpoch,
    UnknownActor,
    InvalidSize,
    RateLimited,
    InvalidTick,
    TooFarAhead,
    Late,
    DuplicateTick,
    DuplicateAction
}

/// <summary>Wire disposition (plugins/network-sync/protocol/wire-v2.json).</summary>
internal enum WireInputDisposition
{
    Accepted,
    Late,
    Duplicate,
    Rejected
}

internal static class InputDispositionWire
{
    /// <summary>The single mapping from acceptance reasons to the wire disposition.</summary>
    public static WireInputDisposition ToWire(this InputDisposition disposition) => disposition switch
    {
        InputDisposition.Accepted => WireInputDisposition.Accepted,
        InputDisposition.Late => WireInputDisposition.Late,
        InputDisposition.DuplicateTick or InputDisposition.DuplicateAction => WireInputDisposition.Duplicate,
        InputDisposition.WrongMatch or InputDisposition.WrongEpoch or InputDisposition.UnknownActor
            or InputDisposition.InvalidSize or InputDisposition.RateLimited or InputDisposition.InvalidTick
            or InputDisposition.TooFarAhead => WireInputDisposition.Rejected,
        _ => throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null)
    };
}
