using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.Runtime.Service;

/// <summary>
/// Routes the exact relocation wire protocol into the target runtime that
/// owns the temporary queue, restore, target-only CAS, and dispatch opening.
/// </summary>
internal sealed class ZLinkCanonicalRelocationTargetOwner(
    RoutingId localNodeRid,
    ulong localNodeGeneration,
    ZLinkDrainAdmissionGate drainAdmission,
    ZLinkTargetPreparationRegistry preparations,
    string localMeshName,
    ZLinkSpotRetireTargetRuntime? targetRuntime = null,
    ZLinkStandaloneActorRelocationRuntime? standaloneActorRuntime = null,
    Func<ZLinkRelocationEnvelope, CancellationToken, ValueTask>? awaitTargetReady = null,
    Func<bool>? targetOwnerAdmissionOpen = null,
    Func<RoutingId, ulong, Pb.ActorLeft, Task>? submitSourceMembershipLeave = null,
    Action<RoutingId, ulong>? retireSourceMembershipNotices = null
) : ICanonicalRelocationTarget
{
    private readonly Func<ZLinkRelocationEnvelope, CancellationToken, ValueTask> _awaitTargetReady =
        awaitTargetReady ?? (static (_, _) => ValueTask.CompletedTask);

    public void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration) =>
        retireSourceMembershipNotices?.Invoke(sender, senderGeneration);

    public bool TrySubmitSourceMembershipLeave(
        RoutingId sender,
        ulong senderGeneration,
        Pb.ActorLeft command
    )
    {
        if (submitSourceMembershipLeave is null)
            return false;

        _ = submitSourceMembershipLeave(sender, senderGeneration, command);
        return true;
    }

    public Func<Task<bool>>? ConfirmSpotIngress(
        SpotRelocationIngress request,
        CancellationToken cancellationToken
    ) => targetRuntime?.ConfirmSpotIngress(localNodeRid, request, cancellationToken);

    public ValueTask<Func<ValueTask>?> ClaimJoinPreparationAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid,
        Func<TimeProvider, TimeSpan> captureArrival
    )
    {
        ValidateAttempt(prepare, authenticatedSourceNodeRid);
        return prepare.Object.Kind == 1 && standaloneActorRuntime is not null
            ? standaloneActorRuntime.ClaimJoinPreparationAsync(prepare, captureArrival)
            : ValueTask.FromResult<Func<ValueTask>?>(null);
    }

    public async ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        RoutingId authenticatedSourceNodeRid,
        ZLinkCanonicalRelocationPreparationLease lease,
        CancellationToken cancellationToken
    )
    {
        ValidateAttempt(prepare, authenticatedSourceNodeRid);
        var (context, claim) = await ClaimInventoryAsync(
                prepare,
                envelope,
                lease.Clock,
                cancellationToken
            )
            .ConfigureAwait(false);
        try
        {
            // Host relocation §14: one new-owner lease covers Actor and SPOT
            // staging. Shutdown waits for accepted admissions before closing targets.
            if (!drainAdmission.TryEnterActorAdmission(out var ownerAdmission))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "Relocation target admission is sealed for drain."
                );
            using var ownerAdmissionLease = ownerAdmission;
            if (targetOwnerAdmissionOpen?.Invoke() == false)
                throw Unavailable("Relocation target owner admission is closed.");
            await WaitForTargetReadinessAsync(prepare, envelope, cancellationToken)
                .ConfigureAwait(false);

            switch (ObjectKind(prepare.Object.Kind))
            {
                case ZLinkPlacementObjectKind.Actor:
                    if (standaloneActorRuntime is null)
                        throw Unavailable("Standalone Actor target relocation is not configured.");
                    await standaloneActorRuntime
                        .StageTargetAsync(
                            prepare,
                            envelope,
                            authenticatedSourceNodeRid,
                            cancellationToken,
                            claim
                        )
                        .ConfigureAwait(false);
                    break;
                case ZLinkPlacementObjectKind.UserSpot:
                case ZLinkPlacementObjectKind.InstanceSpot:
                    if (targetRuntime is null)
                        throw Unavailable("SPOT target relocation is not configured.");
                    await targetRuntime
                        .StageCanonicalInboundAsync(
                            context!,
                            envelope,
                            authenticatedSourceNodeRid,
                            cancellationToken,
                            claim
                        )
                        .ConfigureAwait(false);
                    break;
                default:
                    throw new InvalidDataException(
                        $"Command {(byte)WireCommand.RelocationPrepare} object kind is invalid."
                    );
            }
        }
        finally
        {
            if (claim is not null)
                preparations.FinishPreparation(claim);
        }

        lease.MarkPrepared(
            ObjectKind(prepare.Object.Kind) == ZLinkPlacementObjectKind.Actor
                ? claim?.Terminal
                : null
        );

        return new ZLinkServiceWireCodec.RelocationReadyRecord(
            prepare.RelocationId,
            prepare.TargetAttemptGeneration,
            prepare.Coordinator,
            prepare.Target,
            prepare.Object,
            ZLinkRelocationRole.Target
        );
    }

    private async ValueTask<(
        ZLinkCanonicalSpotStageContext? Context,
        ZLinkTargetPreparation? Claim
    )> ClaimInventoryAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        TimeProvider clock,
        CancellationToken cancellationToken
    )
    {
        var kind = ObjectKind(prepare.Object.Kind);
        using var timeout = new CancellationTokenSource(Timeout.InfiniteTimeSpan, clock);
        ZLinkCanonicalSpotStageContext? context = null;
        ZLinkTargetPreparation? claim;
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            drainAdmission.ShutdownStartedToken,
            timeout.Token
        );
        try
        {
            while (true)
            {
                waiting.Token.ThrowIfCancellationRequested();
                if (kind != ZLinkPlacementObjectKind.Actor && targetRuntime is not null)
                    context = await targetRuntime
                        .ReadStageContextAsync(localMeshName, prepare, envelope, waiting.Token)
                        .ConfigureAwait(false);
                waiting.Token.ThrowIfCancellationRequested();
                ZLinkAuthorityKey[] keys = context is null
                    ? [ZLinkActorAuthorityPayloadCodec.AuthorityKey(prepare.Object.ObjectId)]
                    : context
                        .Actors.Select(actor =>
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                        )
                        .Append(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(context.SpotId))
                        .Distinct()
                        .ToArray();
                claim = new(prepare, keys);
                var previous = preparations.ClaimPreparation(claim);
                if (previous is null)
                    return (context, claim);
                if (previous.Prepare == prepare && previous.HasStage)
                    return (context, null);
                var remaining =
                    DateTimeOffset.FromUnixTimeMilliseconds(checked((long)prepare.DeadlineUnixMs))
                    - clock.GetUtcNow();
                if (remaining <= TimeSpan.Zero)
                    timeout.Cancel();
                else
                    timeout.CancelAfter(remaining);
                if (
                    previous.Prepare.RelocationId == prepare.RelocationId
                    && !previous.Prepared.IsCompleted
                )
                    await previous.Prepared.WaitAsync(waiting.Token).ConfigureAwait(false);
                else
                    await previous.WaitAsync(claim, waiting.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
            when (drainAdmission.ShutdownStartedToken.IsCancellationRequested)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "Relocation target is stopping."
            );
        }
        catch (OperationCanceledException)
            when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Relocation preparation deadline elapsed."
            );
        }
    }

    public void ReadySubmitted(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        ValidateAttempt(prepare, authenticatedSourceNodeRid);
        switch (ObjectKind(prepare.Object.Kind))
        {
            case ZLinkPlacementObjectKind.Actor when standaloneActorRuntime is not null:
                if (
                    standaloneActorRuntime.MarkTargetReadySubmitted(
                        prepare,
                        authenticatedSourceNodeRid
                    )
                )
                    standaloneActorRuntime.ScheduleTargetCutoverWarning(prepare);
                return;
            case ZLinkPlacementObjectKind.UserSpot
            or ZLinkPlacementObjectKind.InstanceSpot when targetRuntime is not null:
                targetRuntime.ScheduleCanonicalCutoverWarning(prepare);
                return;
            default:
                throw Unavailable("The relocation target is not configured.");
        }
    }

    public void ReadySubmissionFailed(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        ValidateAttempt(prepare, authenticatedSourceNodeRid);
        if (
            ObjectKind(prepare.Object.Kind) == ZLinkPlacementObjectKind.Actor
            && standaloneActorRuntime is not null
            && standaloneActorRuntime.MarkTargetReadySubmissionFailed(
                prepare,
                authenticatedSourceNodeRid
            )
        )
            standaloneActorRuntime.ScheduleTargetCutoverWarning(prepare);
    }

    public ValueTask AbortPreparedAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        ValidateAttempt(prepare, authenticatedSourceNodeRid);
        return ObjectKind(prepare.Object.Kind) switch
        {
            ZLinkPlacementObjectKind.Actor when standaloneActorRuntime is not null =>
                standaloneActorRuntime.AbortTargetAsync(prepare, authenticatedSourceNodeRid),
            ZLinkPlacementObjectKind.UserSpot
            or ZLinkPlacementObjectKind.InstanceSpot when targetRuntime is not null =>
                targetRuntime.AbortCanonicalPreparedTargetAsync(
                    prepare,
                    authenticatedSourceNodeRid
                ),
            _ => ValueTask.CompletedTask,
        };
    }

    public ValueTask StageDataAsync(
        ZLinkServiceWireCodec.RelocationDataRecord data,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        ValidateAttempt(data, authenticatedSourceNodeRid);
        return ObjectKind(data.Object.Kind) switch
        {
            ZLinkPlacementObjectKind.Actor when standaloneActorRuntime is not null =>
                standaloneActorRuntime.AppendTargetDataAsync(
                    data,
                    authenticatedSourceNodeRid,
                    cancellationToken
                ),
            ZLinkPlacementObjectKind.UserSpot
            or ZLinkPlacementObjectKind.InstanceSpot when targetRuntime is not null =>
                targetRuntime.AppendCanonicalInboundDataAsync(
                    data,
                    authenticatedSourceNodeRid,
                    cancellationToken
                ),
            _ => throw Unavailable("The relocation data target is not configured."),
        };
    }

    public ValueTask CutoverAsync(
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        ValidateAttempt(cutover, authenticatedSourceNodeRid);
        return ObjectKind(cutover.Object.Kind) switch
        {
            ZLinkPlacementObjectKind.Actor when standaloneActorRuntime is not null =>
                standaloneActorRuntime.CutoverTargetAsync(
                    cutover,
                    authenticatedSourceNodeRid,
                    cancellationToken
                ),
            ZLinkPlacementObjectKind.UserSpot
            or ZLinkPlacementObjectKind.InstanceSpot when targetRuntime is not null =>
                targetRuntime.CutoverCanonicalInboundAsync(
                    cutover,
                    authenticatedSourceNodeRid,
                    cancellationToken
                ),
            _ => throw Unavailable("The relocation cutover target is not configured."),
        };
    }

    private async ValueTask WaitForTargetReadinessAsync(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationEnvelope envelope,
        CancellationToken cancellationToken
    )
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var remaining =
            DateTimeOffset.FromUnixTimeMilliseconds(checked((long)prepare.DeadlineUnixMs))
            - DateTimeOffset.UtcNow;
        if (remaining <= TimeSpan.Zero)
            deadline.Cancel();
        else
            deadline.CancelAfter(remaining);
        try
        {
            await _awaitTargetReady(envelope, deadline.Token).ConfigureAwait(false);
            deadline.Token.ThrowIfCancellationRequested();
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw Unavailable(
                "The relocation target RouteMesh or bound Session route is not ready."
            );
        }
    }

    private void ValidateAttempt(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        RoutingId authenticatedSourceNodeRid
    )
    {
        if (
            prepare.InitiatorRole != ZLinkRelocationRole.Source
            || prepare.SourceNodeRid != authenticatedSourceNodeRid
            || prepare.Coordinator.NodeRid != authenticatedSourceNodeRid
            || prepare.Coordinator.NodeGeneration != prepare.SourceNodeGeneration
            || prepare.Target.NodeRid != localNodeRid
            || prepare.Target.NodeGeneration != localNodeGeneration
        )
            throw new InvalidDataException(
                $"Command {(byte)WireCommand.RelocationPrepare} does not match its authenticated physical route."
            );
    }

    private static void ValidateAttempt(
        ZLinkServiceWireCodec.RelocationDataRecord data,
        RoutingId authenticatedSourceNodeRid
    )
    {
        if (
            data.SenderRole != ZLinkRelocationRole.Source
            || data.Coordinator.NodeRid != authenticatedSourceNodeRid
        )
            throw new InvalidDataException(
                $"Command {(byte)WireCommand.RelocationData} does not match its authenticated source."
            );
    }

    private static void ValidateAttempt(
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        RoutingId authenticatedSourceNodeRid
    )
    {
        if (
            cutover.SenderRole != ZLinkRelocationRole.Source
            || cutover.Coordinator.NodeRid != authenticatedSourceNodeRid
        )
            throw new InvalidDataException(
                $"Command {(byte)WireCommand.RelocationCutover} does not match its authenticated source."
            );
    }

    private static ZLinkPlacementObjectKind ObjectKind(byte kind) =>
        kind switch
        {
            1 => ZLinkPlacementObjectKind.Actor,
            2 => ZLinkPlacementObjectKind.UserSpot,
            3 => ZLinkPlacementObjectKind.InstanceSpot,
            _ => throw new InvalidDataException("The relocation object kind is invalid."),
        };

    private static ZLinkFrameworkException Unavailable(string message) =>
        new(ZLinkFrameworkErrorKind.Unavailable, message, ZLinkRetryAdvice.RetryAfterBackoff);
}
