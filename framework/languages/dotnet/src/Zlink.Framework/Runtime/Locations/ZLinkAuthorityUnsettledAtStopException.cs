namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Host relocation §14: a source-side Store operation failed at the stop deadline,
/// so the Join caller gets <c>Unavailable</c> and retries.
/// </summary>
internal enum ZLinkAuthorityStopFailureReason
{
    AuthorityUnsettled = 0,
    SourcePreservedCleanupFailed = 1,
}

internal sealed class ZLinkAuthorityUnsettledAtStopException(
    ZLinkAuthorityStopFailureReason reason = ZLinkAuthorityStopFailureReason.AuthorityUnsettled,
    Exception? innerException = null
)
    : Exception(
        $"Actor relocation Store operation failed at the stop deadline ({reason}).",
        innerException
    )
{
    internal ZLinkAuthorityStopFailureReason Reason { get; } = reason;

    internal static ZLinkAuthorityUnsettledAtStopException ClassifyStopFailure(
        bool sourcePreserved,
        Exception? error = null
    ) =>
        new(
            sourcePreserved
                ? ZLinkAuthorityStopFailureReason.SourcePreservedCleanupFailed
                : ZLinkAuthorityStopFailureReason.AuthorityUnsettled,
            error
        );
}
