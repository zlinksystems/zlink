namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkRelocationCompletionStore(IZLinkLocationRepository authorities)
{
    internal ValueTask<ZLinkRelocationReplyRow?> PublishAsync(
        ZLinkRelocationReplyRow result,
        Func<string> failureReply,
        CancellationToken cancellationToken
    ) =>
        authorities.UpdateRelocationReplyAsync(
            result,
            BoundPendingResult(result, failureReply),
            cancellationToken
        );

    internal ValueTask<ZLinkRelocationReplyRow?> AcknowledgeAsync(
        ZLinkRelocationReplyRow row,
        ZLinkRelocationCompletionDelivery evidence,
        CancellationToken cancellationToken
    )
    {
        if (
            evidence
            is ZLinkRelocationCompletionDelivery.Accepted
                or ZLinkRelocationCompletionDelivery.Pending
        )
            throw new ArgumentOutOfRangeException(nameof(evidence));
        return authorities.UpdateRelocationReplyAsync(
            row,
            row with
            {
                Entry = row.Entry with { Delivery = evidence },
            },
            cancellationToken
        );
    }

    internal ValueTask<ZLinkRelocationReplyRow?> RenewAsync(
        ZLinkRelocationReplyRow row,
        CancellationToken cancellationToken
    ) =>
        authorities.UpdateRelocationReplyAsync(
            row,
            row with
            {
                Entry = row.Entry with { Delivery = ZLinkRelocationCompletionDelivery.Accepted },
            },
            cancellationToken
        );

    private static ZLinkRelocationReplyRow BoundPendingResult(
        ZLinkRelocationReplyRow result,
        Func<string> failureReply
    )
    {
        var pending = result with
        {
            Entry = result.Entry with { Delivery = ZLinkRelocationCompletionDelivery.Pending },
        };
        if (pending.FitsTerminalValue())
            return pending;
        var fallback = pending with { Entry = pending.Entry with { Reply = failureReply() } };
        if (!fallback.FitsTerminalValue())
            throw new ZLinkRelocationDataLostException(
                "Relocation reply fallback exceeds the Store value bound."
            );
        return fallback;
    }
}
