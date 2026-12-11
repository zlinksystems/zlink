using System.Diagnostics;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>Separates caller validation and settled relocation failures from uncertain Store calls.</summary>
internal static class ZLinkLocationStoreFailure
{
    internal static ZLinkFrameworkException UnreadableAuthority(
        ZLinkAuthorityKey authority,
        ZLinkStoreKey key,
        Exception error
    )
    {
        var isActor = ZLinkAuthorityKeyCodec.TryDecodeActor(authority, out var id);
        if (!isActor)
            id = ZLinkAuthorityKeyCodec.DecodeSpot(authority);
        var kind = isActor ? "Actor" : "Spot";
        var message = $"Unreadable {kind} authority '{id}' at Location Store key "
            + $"'{key.Value.Replace("\0", @"\0", StringComparison.Ordinal)}'.";
        Trace.TraceError("{0} {1}", message, error.Message);
        return new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost, message, innerException: error
        );
    }

    // A failed provider call may have applied a CAS. Read its authority to settle it.
    internal static bool IsIndeterminate(Exception error, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested
        && error
            is not (
                ArgumentException
                or ZLinkRelocationTargetSettledException
                or ZLinkRelocationReplyBatchLimitException
                or ZLinkRelocationDataLostException
                or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DataLost }
                or ZLinkAuthorityGenerationExhaustedException
            );

    // A failed read, blob operation or relay can be retried after unavailability.
    internal static bool IsUnavailable(Exception error, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested
        && error is not ZLinkRelocationDataLostException
        && error
            is IOException
                or TimeoutException
                or ZLinkFrameworkException
                {
                    Kind: ZLinkFrameworkErrorKind.Unavailable
                        or ZLinkFrameworkErrorKind.Rejected
                        or ZLinkFrameworkErrorKind.DeadlineExceeded,
                };
}
