using System.Diagnostics;
using Systems.Zlink;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>Separates caller validation and settled relocation failures from uncertain Store calls.</summary>
internal static class ZLinkLocationStoreFailure
{
    internal static ZLinkFrameworkException IsolatedAuthority(ZLinkAuthorityKey key) =>
        UnreadableAuthority(
            key,
            ZLinkProviderLocationRepository.AuthorityMetaKey(key),
            new InvalidDataException("The authority is isolated.")
        );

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
        var message =
            $"Unreadable {kind} authority '{id}' at Location Store key "
            + $"'{key.Value.Replace("\0", @"\0", StringComparison.Ordinal)}'.";
        ObserveDataLost(authority, error, key.Value);
        return new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost,
            message,
            innerException: error
        );
    }

    internal static void ObserveDataLost(
        ZLinkAuthorityKey authority,
        Exception error,
        string? storeKey = null
    ) => ObserveDataLost(storeKey ?? authority.Value, error, authority.Value);

    internal static void ObserveDataLost(
        string storeKey,
        Exception error,
        string? authority = null
    ) =>
        Trace.TraceError(
            "DataLost at Location Store key '{0}' (authority '{1}'): {2}",
            storeKey.Replace("\0", @"\0", StringComparison.Ordinal),
            authority,
            error.Message
        );

    internal static bool CanReadTypedAuthorityPayload(
        ReadOnlySpan<byte> payload,
        ZLinkPlacementObjectKind kind
    )
    {
        if (kind == ZLinkPlacementObjectKind.Actor)
            return ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(payload, out _);
        payload = ZLinkRelocationAuthorityPayloadCodec.ApplicationPayloadOrOriginal(payload);
        return kind switch
        {
            ZLinkPlacementObjectKind.UserSpot => ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                payload,
                out _
            ),
            ZLinkPlacementObjectKind.InstanceSpot =>
                ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(payload, out _),
            _ => false,
        };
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
    internal static bool IsUnavailable(Exception error, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested || error is ZLinkRelocationDataLostException)
            return false;

        if (
            error
                is IOException
                    or TimeoutException
                    or ZLinkFrameworkException
                    { RetryAdvice: ZLinkRetryAdvice.RetryAfterBackoff }
        )
            return true;

        for (Exception? current = error; current is not null; current = current.InnerException)
            if (
                current
                    is ZlinkSubmitException
                    {
                        Result: ZlinkSubmitException.ErrorCode.Backpressured
                            or ZlinkSubmitException.ErrorCode.NotConnected
                            or ZlinkSubmitException.ErrorCode.NotFound,
                    }
            )
                return true;

        return false;
    }

    // A failed authority read can be retried only after transient unavailability,
    // never on cancellation, disposal, or permanent errors.
    internal static bool IsTransientReadFailure(
        Exception error,
        CancellationToken cancellationToken
    ) => IsUnavailable(error, cancellationToken);
}
