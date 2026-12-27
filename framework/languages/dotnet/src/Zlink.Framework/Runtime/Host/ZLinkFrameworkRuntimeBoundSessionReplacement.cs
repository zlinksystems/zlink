using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Host;

internal sealed partial class ZLinkFrameworkRuntime
{
    internal bool TryHandleBoundSessionReplacedNotification(
        RoutingId receivingNodeRid,
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord record
    )
    {
        var retired = record.RetiredSession;
        var authority = record.ActorAuthority;
        if (
            retired.SessionOwnerNodeRid != receivingNodeRid
            || sourceNodeRid != authority.TargetNodeRid
        )
            return false;

        var state = _state;
        var nodeRuntime = state is null
            ? null
            : AwaitStateLane(
                state.RunStateAsync(() =>
                    state.SpotNodes.Values.SingleOrDefault(node =>
                        node.Node.RoutingId == receivingNodeRid
                    )
                )
            );
        if (nodeRuntime?.LocalSessionOwner is not { } sessionOwner)
        {
            Flow.TraceSessionBindingControlDrop(
                sourceNodeRid,
                authority.ActorId,
                "boundSessionReplaced",
                ZLinkMessageFlowReason.LocationUnavailable
            );
            return false;
        }
        if (
            !sessionOwner.IdentifiesSessionOwner(
                retired.SessionOwnerNodeRid,
                retired.SessionOwnerNodeGeneration,
                retired.SessionOwnerId,
                retired.SessionOwnerLeaseGeneration
            )
        )
        {
            Flow.TraceSessionBindingControlDrop(
                sourceNodeRid,
                authority.ActorId,
                "boundSessionReplaced",
                ZLinkMessageFlowReason.StaleTarget
            );
            return false;
        }

        return HandleSessionReplacement(record);
    }

    internal bool HandleSessionReplacement(ZLinkServiceWireCodec.BoundSessionReplacedRecord record)
    {
        var authority = record.ActorAuthority;
        var retired = record.RetiredSession;
        var (context, pending) = AwaitStateLane(
            _actorBoundSessionCoordinator._sessionBindings.RetireSessionAsync(record)
        );
        if (context?.SessionRuntime is not { } session)
            return false;

        return session.TryEnqueueActorBindingReplaced(
            authority.ActorId,
            retired.SessionOwnerNodeRid,
            retired.SessionOwnerNodeGeneration,
            retired.SessionOwnerId,
            retired.SessionOwnerLeaseGeneration,
            retired.SessionRid,
            retired.RetiredBindingGeneration,
            pending
        );
    }

    internal ZLinkSessionBindingEntry? GetExactRetiredSessionBinding(
        ZLinkActorId actorId,
        RoutingId sessionOwnerNodeRid,
        RoutingId sessionRid,
        ulong sessionOwnerNodeGeneration,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        ulong bindingGeneration
    ) =>
        _actorBoundSessionCoordinator.GetExactRetiredSessionBinding(
            actorId,
            sessionOwnerNodeRid,
            sessionRid,
            sessionOwnerNodeGeneration,
            sessionOwnerId,
            sessionOwnerLeaseGeneration,
            bindingGeneration
        );

    private void ScheduleBoundSessionReplacedNotification(
        IZLinkBackendSpotNode sourceNode,
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord record
    )
    {
        if (sourceNode is not IZLinkBackendBoundSessionReplacementNotifications sender)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"bound_session_replaced_sender_missing target={targetNodeRid}"
            );
            return;
        }

        if (
            !TryRunDetached(
                $"bound-session-replaced:{record.ActorAuthority.ActorId}:{record.RetiredSession.SessionRid}",
                async cancellationToken =>
                {
                    _ = await ZLinkBoundSessionReplacementAdmissionRetry
                        .RunAsync(
                            () =>
                            {
                                try
                                {
                                    if (
                                        sender.TrySendBoundSessionReplacedNotification(
                                            targetNodeRid,
                                            record
                                        )
                                    )
                                    {
                                        ZLinkFrameworkDebugLog.SpotDiscovery(
                                            $"bound_session_replaced_sent actor={record.ActorAuthority.ActorId} target={targetNodeRid} session={record.RetiredSession.SessionRid}"
                                        );
                                        return true;
                                    }
                                    ZLinkFrameworkDebugLog.SpotDiscovery(
                                        $"bound_session_replaced_retry actor={record.ActorAuthority.ActorId} target={targetNodeRid} session={record.RetiredSession.SessionRid}"
                                    );
                                }
                                catch (Exception failure)
                                {
                                    TryReportUnhandledCallbackException(failure);
                                }
                                return false;
                            },
                            Registration.DefaultRequestTimeout,
                            TimeProvider.System,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
            )
        )
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"bound_session_replaced_detached_not_started actor={record.ActorAuthority.ActorId} target={targetNodeRid} session={record.RetiredSession.SessionRid}"
            );
        }
    }
}

internal static class ZLinkBoundSessionReplacementAdmissionRetry
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(10);

    internal static async ValueTask<bool> RunAsync(
        Func<bool> trySubmit,
        TimeSpan timeout,
        TimeProvider timeProvider,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(trySubmit);
        ArgumentNullException.ThrowIfNull(timeProvider);
        if (timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(timeout));

        var startedAt = timeProvider.GetTimestamp();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (trySubmit())
                return true;

            var elapsed = timeProvider.GetElapsedTime(startedAt);
            if (elapsed >= timeout)
                return false;
            var remaining = timeout - elapsed;
            await Task.Delay(
                    remaining < RetryInterval ? remaining : RetryInterval,
                    timeProvider,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }
}
