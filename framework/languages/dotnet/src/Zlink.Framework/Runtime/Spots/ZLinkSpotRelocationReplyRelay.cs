namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkRelocationReplyTarget(
    Func<
        ZLinkServiceWireCodec.ReplyRelayRecord,
        IReadOnlyList<Message>,
        ZLinkRelocationReplyCompletion
    > complete
) : IRelocationReplyRelayTarget
{
    public async ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord?> RelayAsync(
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        IReadOnlyList<Message> payload,
        CancellationToken cancellationToken
    )
    {
        var consumed = false;
        try
        {
            if (
                relay.Coordinator.NodeRid != sourceNodeRid
                || relay.Coordinator.NodeGeneration != sourceNodeGeneration
            )
                return null;
            cancellationToken.ThrowIfCancellationRequested();
            var completion = complete(relay, payload);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"canonical_reply_relay_completion operation={relay.OperationId.High:x16}{relay.OperationId.Low:x16} reply_route={relay.ReplyRouteId:x16} state={completion.State}"
            );
            if (completion.State == ZLinkRelocationReplyCompletionState.NotFound)
                return null;
            consumed = true;
            if (completion.Completion is { } processing)
            {
                await processing
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                cancellationToken.ThrowIfCancellationRequested();
            }
            return new ZLinkServiceWireCodec.ReplyRelayAckRecord(
                relay.RelocationId,
                relay.Coordinator,
                relay.OperationId,
                relay.ReplyRouteId,
                completion.RequestSource,
                (byte)completion.State
            );
        }
        finally
        {
            if (!consumed)
                ZLinkMessageParts.DisposeAll(payload);
        }
    }
}
