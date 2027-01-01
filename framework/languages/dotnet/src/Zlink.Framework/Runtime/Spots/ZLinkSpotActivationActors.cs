using System.Runtime.ExceptionServices;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Spots;

internal abstract partial class ZLinkSpotActivation
{
    internal void ForgetDiscardedActorMembership(IZLinkActor actor)
    {
        if (_actors.RemoveIfCurrent(actor))
            SignalPerActorMembersDrainedIfNeeded();
    }

    private readonly HashSet<ZLinkActorId> _actorsLeavingForEntrySpot = [];

    protected internal ValueTask LeaveActorFromContextAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        EnsureContextOperationAllowed();
        // LeaveActorFromContextAsync checks spot execution right like any new work.
        if (ExecutionStatus != ZLinkObjectExecutionStatus.Allowed)
            throw _runtime.LocationLifecycle?.RuntimeOwnerAdmissionClosed()
                ?? new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "The Spot execution right is closed."
                );
        ArgumentNullException.ThrowIfNull(actor);
        var leaveLease = _runtime.DrainAdmission.EnterSpotAdmission();
        try
        {
            var state = _runtime.GetOrCreateActorState(actor.Context.ActorId);
            cancellationToken.ThrowIfCancellationRequested();
            var dispatch = state.CurrentDispatch;
            var ownsTransition = dispatch?.TryUseJoinedTurn() != true;
            if (ownsTransition)
                state.ReserveMembershipTransition();

            // Read the source only while holding this Actor's transition.
            var source = state.LiveActivation;
            if (!ReferenceEquals(source, this))
            {
                if (ownsTransition)
                    state.ReleaseMembershipTransition();
                else
                    dispatch!.BeginJoined();
                if (source is not null)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NotFound,
                        "Actor is not a member of this Spot."
                    );
                leaveLease.Dispose();
                return ValueTask.CompletedTask;
            }

            void Release()
            {
                if (ownsTransition)
                    state.ReleaseMembershipTransition();
                leaveLease.Dispose();
            }

            // Cancellation ends the caller's wait. The admitted move retains its
            // transition and drain lease until the Store has decided.
            ValueTask Submit(CancellationToken _)
            {
                using var suppressed = ZLinkSerialTurn.Suppress();
                var pending = RunLeaveWithLeaseAsync(actor, Release);
                return cancellationToken.CanBeCanceled && !pending.IsCompleted
                    ? new ValueTask(pending.AsTask().WaitAsync(cancellationToken))
                    : pending;
            }

            return ZLinkSerialTurn.Current is { } turn
                ? turn.YieldFrameworkCallAsync(Submit, CancellationToken.None)
                : Submit(default);
        }
        catch
        {
            leaveLease.Dispose();
            throw;
        }
    }

    private async ValueTask RunLeaveWithLeaseAsync(IZLinkActor actor, Action release)
    {
        try
        {
            using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(
                _runtime.ShutdownToken,
                _runtime.ForceStopToken
            );
            var cancellationToken = lifetime.Token;
            if (ReferenceEquals(ZLinkSpotAmbientContext.CurrentOrDefault, this))
                await LeaveActorCoreAsync(actor, cancellationToken).ConfigureAwait(false);
            else
                await _serial
                    .ExecuteLifecycleAsync(
                        (activation, ct) => activation.LeaveActorCoreAsync(actor, ct),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }
        finally
        {
            release();
        }
    }

    public bool TryResolveActorJoinDescriptor(out ZLinkSpotActorJoinDescriptor? descriptor)
    {
        return _actorJoins.TryResolve(out descriptor);
    }

    public bool TryResolveActorPacketDescriptor(
        Type actorType,
        ZlinkStreamHeader header,
        out ZLinkSpotActorPacketDescriptor? descriptor
    )
    {
        descriptor = null;
        return _actorHandlers is not null
            && _actorHandlers.TryResolve(actorType, header, out descriptor);
    }

    public bool TryGetJoinedActor(string actorId, out IZLinkActor? actor)
    {
        return _actors.TryGetActor(ZLinkActorId.FromBoundary(actorId, nameof(actorId)), out actor);
    }

    public async ValueTask<ZLinkSpotActorJoinResult> JoinActorAsync(
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        if (ExecutionStatus != ZLinkObjectExecutionStatus.Allowed)
            throw _runtime.LocationLifecycle?.RuntimeOwnerAdmissionClosed()
                ?? new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "The Spot execution right is closed."
                );
        ArgumentNullException.ThrowIfNull(request);

        if (!_actorJoins.TryResolve(out var descriptor) || descriptor is null)
            throw new InvalidOperationException(
                $"SPOT '{Spot.GetType()}' does not declare an actor join callback."
            );

        TraceActorJoin(ZLinkMessageFlowOutcome.Received, actor.Context.ActorId);
        var state = new ActorJoinCallState(actor, request, descriptor);
        if (ReferenceEquals(ZLinkSpotAmbientContext.CurrentOrDefault, this))
            await AdmitAndCommitActorJoinAsync(state, cancellationToken).ConfigureAwait(false);
        else
            try
            {
                await _serial
                    .ExecuteLifecycleAsync(
                        async (activation, ct) =>
                        {
                            try
                            {
                                await activation
                                    .AdmitAndCommitActorJoinAsync(state, ct)
                                    .ConfigureAwait(false);
                                state.Ended.TrySetResult();
                            }
                            catch (Exception failure)
                            {
                                state.Ended.TrySetException(failure);
                                _ = state.Ended.Task.Exception;
                                throw;
                            }
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (state.CommitStarted)
            {
                // The deadline bounds the wait for the commit, not what follows it: the Store
                // decides the result, and OnJoinedActor ends before the Join completes.
                await state.Ended.Task.ConfigureAwait(false);
            }

        TraceActorJoin(ZLinkMessageFlowOutcome.Replied, actor.Context.ActorId);
        return state.Result;
    }

    private async ValueTask AdmitAndCommitActorJoinAsync(
        ActorJoinCallState state,
        CancellationToken cancellationToken
    )
    {
        state.Result = await InvokeActorJoinAsync(
                state.Descriptor,
                state.Actor,
                state.Request,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (!state.Result.Accepted)
            return;
        state.CommitStarted = true;
        await CommitActorJoinCoreAsync(state.Actor, cancellationToken).ConfigureAwait(false);
    }

    private void TraceActorJoin(ZLinkMessageFlowOutcome outcome, string actorId)
    {
        if (!_runtime.Flow.Enabled(outcome))
            return;

        _runtime.Flow.Trace(
            new ZLinkMessageFlowEvent(
                outcome,
                ZLinkDispatchErrorSurface.SpotActor,
                ZLinkDispatchMessageKind.ActorRequest,
                "JoinSpot",
                ChannelName,
                ActorId: actorId,
                SpotId: SpotId.ToString()
            )
        );
    }

    public async ValueTask<ZLinkSpotActorJoinResult> AdmitRemoteActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!_actorJoins.TryResolve(out var descriptor) || descriptor is null)
            throw new InvalidOperationException(
                $"SPOT '{Spot.GetType()}' does not declare an actor join callback."
            );

        var state = new ActorJoinAdmissionCallState(actorId, request, descriptor);
        if (ReferenceEquals(ZLinkSpotAmbientContext.CurrentOrDefault, this))
        {
            state.Result = await HandlerInvoker
                .InvokeActorJoinAsync(
                    state.Descriptor,
                    state.ActorId,
                    state.Request,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return state.Result;
        }

        await _serial.ExecuteLifecycleAsync(
            async (activation, ct) =>
            {
                state.Result = await activation.HandlerInvoker.InvokeActorJoinAsync(
                    state.Descriptor,
                    state.ActorId,
                    state.Request,
                    ct
                );
            },
            cancellationToken
        );

        return state.Result;
    }

    internal void StageRelocatedPerActorMember(IZLinkActor actor, ZLinkActorRuntimeState actorState)
    {
        ArgumentNullException.ThrowIfNull(actor);
        ArgumentNullException.ThrowIfNull(actorState);
        if (
            ExecutionMode != ZLinkUserSpotExecutionMode.PerActor
            || actor.Context.ActorId != actorState.ActorId
        )
            throw new InvalidOperationException(
                "A relocated Actor can attach only to its exact PerActor User Spot shell."
            );

        actorState.JoinSpot(this);
    }

    internal void PublishRelocatedPerActorMember(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState
    )
    {
        ArgumentNullException.ThrowIfNull(actor);
        ArgumentNullException.ThrowIfNull(actorState);
        if (!ReferenceEquals(actorState.LiveActivation, this))
            throw new InvalidOperationException(
                "A relocated Actor must retain its staged PerActor shell binding "
                    + "until authority publication."
            );
        _actors.Add(actor);
    }

    internal void AbortStagedRelocatedPerActorMember(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState
    ) => DetachRelocatedPerActorMember(actor, actorState);

    internal void DetachRelocatedPerActorMember(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState
    )
    {
        ArgumentNullException.ThrowIfNull(actor);
        ArgumentNullException.ThrowIfNull(actorState);
        _actors.RemoveIfCurrent(actor);
        actorState.LeaveSpotIfCurrent(this);
        SignalPerActorMembersDrainedIfNeeded();
    }

    public ValueTask PrepareTransferredActorJoinAndReplayAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(actor);
        return ReferenceEquals(ZLinkSpotAmbientContext.CurrentOrDefault, this)
            ? PrepareTransferredActorJoinAndReplayCoreAsync(actor, actorState, cancellationToken)
            : ExecuteSerializedAsync(
                static (activation, state, ct) =>
                    activation.PrepareTransferredActorJoinAndReplayCoreAsync(
                        state.Actor,
                        state.ActorState,
                        ct
                    ),
                (Actor: actor, ActorState: actorState),
                cancellationToken
            );
    }

    private async ValueTask PrepareTransferredActorJoinAndReplayCoreAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        CancellationToken cancellationToken
    )
    {
        try
        {
            // Maintenance restores membership without application join callbacks.
            _ = await StageActorMembershipAsync(actor, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            _actors.RemoveIfCurrent(actor);
            actorState.LeaveSpotIfCurrent(this);
            throw;
        }
    }

    internal ValueTask CompleteTransferredActorJoinLifecycleAsync(
        ZLinkActorRuntimeState actorState,
        string handoffId,
        ZLinkRemoteActorJoinReply reply,
        CancellationToken cancellationToken
    )
    {
        var actor =
            actorState.Actor
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorState.ActorId}' has no transferred instance at commit."
            );
        // Leave may yield the Spot gate inside OnJoinedActor. Keep the lifecycle
        // item until the callback returns so the queued OnLeaveActor cannot overtake it.
        return _serial.ExecuteLifecycleAsync(
            (activation, ct) =>
                activation.CompleteTransferredActorJoinLifecycleCoreAsync(
                    actor,
                    actorState,
                    handoffId,
                    reply,
                    ct
                ),
            cancellationToken
        );
    }

    private async ValueTask CompleteTransferredActorJoinLifecycleCoreAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState actorState,
        string handoffId,
        ZLinkRemoteActorJoinReply reply,
        CancellationToken cancellationToken
    )
    {
        if (!actorState.Handoff.TryBeginJoinedNotification(handoffId))
        {
            _ = await actorState
                .Handoff.WaitForPreparationAsync(handoffId, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        try
        {
            await _runtime
                .NotifyCommittedJoinAsync(
                    actor,
                    SpotId,
                    ZLinkDispatchErrorSurface.ActorRelocation,
                    ct => NotifyJoinedActorOnOwnedTurnAsync(actor, actorState, ct),
                    cancellationToken
                )
                .ConfigureAwait(false);
            actorState.Handoff.CompleteJoinedNotification(handoffId, reply);
        }
        catch
        {
            actorState.Handoff.RetryJoinedNotification(handoffId);
            throw;
        }
    }

    internal ValueTask InvokeOwnedActorPacketAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        CancellationToken cancellationToken
    ) =>
        _serial.ExecuteActorOperationAsync(
            state.ActorId,
            static (activation, packet, ct) =>
                activation._dispatcher.ActorPackets.DispatchAsync(
                    packet.Actor,
                    packet.State,
                    packet.Header,
                    packet.Body,
                    ct,
                    packet.SourceSessionRid
                ),
            (
                Actor: actor,
                State: state,
                Header: header,
                Body: body,
                SourceSessionRid: sourceSessionRid
            ),
            cancellationToken
        );

    internal async ValueTask<ZLinkActorReply?> InvokeOwnedActorPacketForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message body,
        RoutingId sourceSessionRid,
        CancellationToken cancellationToken
    )
    {
        ZLinkActorReply? reply = null;
        await _serial
            .ExecuteActorOperationAsync(
                state.ActorId,
                async (activation, _, ct) =>
                {
                    reply = await activation
                        ._dispatcher.ActorPackets.DispatchForReplyAsync(
                            actor,
                            state,
                            header,
                            body,
                            ct,
                            sourceSessionRid
                        )
                        .ConfigureAwait(false);
                },
                state,
                cancellationToken
            )
            .ConfigureAwait(false);
        return reply;
    }

    internal Task DispatchOwnedActorFrameAsync(
        ZLinkBackendActorRef actorRef,
        ZLinkActorHandoffFrame frame,
        Func<ZLinkSpotActorFrame, ZLinkActorReply?, CancellationToken, ValueTask>? complete,
        CancellationToken cancellationToken
    ) =>
        _dispatcher.DispatchOwnedActorFrameAsync(
            ZLinkActorHandoffFrames.Restore(actorRef, [frame]),
            complete,
            cancellationToken
        );

    internal ValueTask RestoreActorAfterFailedHandoffAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        return ReferenceEquals(ZLinkSpotAmbientContext.CurrentOrDefault, this)
            ? RestoreActorAfterFailedHandoffCoreAsync(actor, cancellationToken)
            : ExecuteSerializedAsync(
                static (activation, state, ct) =>
                    activation.RestoreActorAfterFailedHandoffCoreAsync(state, ct),
                actor,
                cancellationToken
            );
    }

    private async ValueTask RestoreActorAfterFailedHandoffCoreAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        _ = await StageActorMembershipAsync(actor, cancellationToken).ConfigureAwait(false);
        await NotifyJoinedActorCoreAsync(actor, cancellationToken).ConfigureAwait(false);
        if (_runtime.LocationLifecycle is { } locations)
        {
            await locations
                .ActorOwnership.NotifyActorJoinedSpotAsync(
                    actor.Context.ActorId,
                    SpotId,
                    ObjectGeneration,
                    cancellationToken,
                    new ActorRef(
                        actor.Context.ActorId,
                        actor.Context.ObjectGeneration,
                        actor.Context.MeshName,
                        NodeRid
                    )
                )
                .ConfigureAwait(false);
        }
    }

    public ValueTask NotifyActorDisconnectedAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken,
        bool callerOwnsDispatchTurn = false
    )
    {
        ArgumentNullException.ThrowIfNull(actor);
        if (callerOwnsDispatchTurn)
            return _serial.ExecuteActorOperationAsync(
                actor.Context.ActorId,
                static (activation, actor, ct) =>
                    activation.NotifyActorDisconnectedCoreAsync(actor, ct),
                actor,
                cancellationToken
            );
        return ReferenceEquals(ZLinkSpotAmbientContext.CurrentOrDefault, this)
            ? NotifyActorDisconnectedCoreAsync(actor, cancellationToken)
            : ExecuteSerializedAsync(
                static (activation, state, ct) =>
                    activation.NotifyActorDisconnectedCoreAsync(state, ct),
                actor,
                cancellationToken
            );
    }

    /// <summary>
    /// Commits the Entry Spot as the membership of an Actor in this Spot. The Actor stays a member
    /// here when the commit fails.
    /// </summary>
    internal async ValueTask CommitActorLeaveAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(actor);
        _ = await _runtime
            .GetOrCreateActorState(actor.Context.ActorId)
            .CommitSpotMembershipAsync(
                activation: null,
                async ct =>
                {
                    if (_runtime.LocationLifecycle is not { } locations)
                        return;
                    var entrySpot =
                        _runtime.GetMeshNodeRuntime(SpotNodeName).EntrySpotActivation
                        ?? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NotFound,
                            $"MeshNode '{SpotNodeName}' does not have an Entry Spot activation."
                        );
                    await locations
                        .ActorOwnership.NotifyActorLeftSpotAsync(
                            ZLinkActorId.FromBoundary(
                                actor.Context.ActorId,
                                nameof(actor.Context.ActorId)
                            ),
                            ZLinkSpotId.FromBoundary(entrySpot.SpotId, nameof(entrySpot.SpotId)),
                            entrySpot.ObjectGeneration,
                            ct
                        )
                        .ConfigureAwait(false);
                },
                publishTargetMembership: null,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>Removes an Actor whose committed membership names another Spot.</summary>
    internal void RemoveDepartedActor(IZLinkActor actor) => _actors.RemoveIfCurrent(actor);

    /// <summary>
    /// Reserves OnLeaveActor ahead of Close. The source callback runs after
    /// the target's OnJoinedActor and cannot change the committed move.
    /// </summary>
    internal void SubmitActorLeft(IZLinkActor actor, Task? joined = null)
    {
        ArgumentNullException.ThrowIfNull(actor);
        _serial.QueueLifecycle(
            async (activation, ct) =>
            {
                if (joined is { IsCompleted: false })
                {
                    if (ZLinkSerialTurn.Current is { } turn)
                        await turn.YieldFrameworkCallAsync(
                                _ => new ValueTask(joined),
                                CancellationToken.None
                            )
                            .ConfigureAwait(false);
                    else
                        await joined.ConfigureAwait(false);
                }
                await activation
                    .CompleteActorLeftAfterCommittedMembershipCoreAsync(actor, ct)
                    .ConfigureAwait(false);
            }
        );
        SignalPerActorMembersDrainedIfNeeded();
    }

    internal async ValueTask SubmitMigratedActorLeftAsync(IZLinkActor actor)
    {
        var outcome = PerActorRelocationClosingOutcome;
        if (
            outcome is null
            && _serial.QueueLifecycle(
                (activation, ct) =>
                    activation.CompleteActorLeftAfterCommittedMembershipCoreAsync(
                        actor,
                        ct,
                        useSpotScope: true
                    )
            )
        )
            return;

        // A relocation plan may be published while the gate rejects this submission.
        outcome ??= PerActorRelocationClosingOutcome;
        if (outcome is not null && await outcome.ConfigureAwait(false))
        {
            _runtime.LogActorHandoff(
                $"source_leave_relocation_closed actor={actor.Context.ActorId} spot={SpotId}"
            );
            return;
        }

        ErrorSink.ReportRuntimeTaskException(
            nameof(SubmitMigratedActorLeftAsync),
            new ZLinkFrameworkException(
                ZLinkAcceptedWorkAdmission.Closed.ErrorKind(),
                "The User Spot source leave notification queue closed before admission."
            )
        );
    }

    private async ValueTask CommitActorJoinCoreAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        if (ZLinkSerialTurn.Current is { } membershipTurn)
            await membershipTurn
                .YieldFrameworkCallAsync(
                    ct => new ValueTask(_membershipPublicationGate.WaitAsync(ct)),
                    cancellationToken
                )
                .ConfigureAwait(false);
        else
            await _membershipPublicationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        Task<(
            ZLinkSpotActivation? PreviousActivation,
            ExceptionDispatchInfo? CallerFailure
        )> publication;
        try
        {
            publication = await _lane
                .RunAsync(() =>
                {
                    EnsureContextOperationAllowed();
                    if (PerActorShellRelocationPlan is not null)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            $"SPOT '{SpotId}' no longer accepts Actor membership after relocation publication.",
                            ZLinkRetryAdvice.RetryAfterStateChange
                        );
                    var operation = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                        Task.Run(CommitMembershipAsync)
                    );
                    _membershipPublication = operation;
                    return operation;
                })
                .ConfigureAwait(false);
        }
        catch
        {
            _membershipPublicationGate.Release();
            throw;
        }
        var outcome = ZLinkSerialTurn.Current is { } turn
            ? await turn.YieldFrameworkCallAsync(
                    _ => new ValueTask<(
                        ZLinkSpotActivation? PreviousActivation,
                        ExceptionDispatchInfo? CallerFailure
                    )>(publication),
                    CancellationToken.None
                )
                .ConfigureAwait(false)
            : await publication.ConfigureAwait(false);

        async Task<(
            ZLinkSpotActivation? PreviousActivation,
            ExceptionDispatchInfo? CallerFailure
        )> CommitMembershipAsync()
        {
            try
            {
                StopToken.ThrowIfCancellationRequested();
                cancellationToken.ThrowIfCancellationRequested();
                var previous = await _runtime
                    .CommitActorToSpotAsync(
                        this,
                        actor,
                        async ct =>
                        {
                            StopToken.ThrowIfCancellationRequested();
                            if (_runtime.LocationLifecycle is not { } locations)
                                return;
                            await locations
                                .ActorOwnership.NotifyActorJoinedSpotAsync(
                                    actor.Context.ActorId,
                                    SpotId,
                                    ObjectGeneration,
                                    ct,
                                    new ActorRef(
                                        actor.Context.ActorId,
                                        actor.Context.ObjectGeneration,
                                        actor.Context.MeshName,
                                        NodeRid
                                    )
                                )
                                .ConfigureAwait(false);
                            _runtime.LogActorHandoff(
                                $"location_committed actor={actor.Context.ActorId} spot={SpotId}"
                            );
                        },
                        () =>
                            AwaitStateLane(
                                _lane.RunAsync(() =>
                                {
                                    _actorsLeavingForEntrySpot.Remove(RuntimeActorId(actor));
                                    _actors.Add(actor);
                                })
                            ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return (previous, null);
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, CancellationToken.None))
            {
                return (null, ExceptionDispatchInfo.Capture(error));
            }
            finally
            {
                _membershipPublicationGate.Release();
            }
        }

        outcome.CallerFailure?.Throw();
        var previousActivation = outcome.PreviousActivation;
        if (ReferenceEquals(previousActivation, this))
            return;

        try
        {
            await _runtime
                .NotifyCommittedJoinAsync(
                    actor,
                    SpotId,
                    ZLinkDispatchErrorSurface.SpotActor,
                    ct =>
                    {
                        var state = _runtime.GetOrCreateActorState(actor.Context.ActorId);
                        return NotifyJoinedActorOnOwnedTurnAsync(actor, state, ct);
                    },
                    StopToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (StopToken.IsCancellationRequested)
        {
            // The stop ended the callback. The Join has committed, so it goes on.
        }
        if (previousActivation is null)
            _runtime.GetSpotNodeRuntime(SpotNodeName).EntrySpotActivation?.SubmitActorLeft(actor);
        else
            previousActivation.SubmitActorLeft(actor);
    }

    private async ValueTask<ZLinkSpotActivation?> StageActorMembershipAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        AwaitStateLane(
            _lane.RunAsync(() => _actorsLeavingForEntrySpot.Remove(RuntimeActorId(actor)))
        );
        _actors.Add(actor);
        return await _runtime
            .JoinActorToSpotAsync(this, actor, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask NotifyJoinedActorOnOwnedTurnAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        CancellationToken cancellationToken
    )
    {
        using var dispatch = state.EnterForwardedDispatchExecution();
        state.CurrentDispatch!.BeginJoined();
        await NotifyJoinedActorCoreAsync(actor, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask NotifyJoinedActorCoreAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        //  "자리에 왔다"만 남기면 해석 성공 여부를 알 수 없다. 결과와 대상까지
        //  함께 남긴다.
        var hasHandlers = _actorHandlers is not null;
        ZLinkSpotActorLifecycleDescriptor? descriptor = null;
        var resolved =
            hasHandlers
            && _actorHandlers!.TryResolveJoined(actor.GetType(), out descriptor)
            && descriptor is not null;
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_joined_hook actor={actor.GetType().Name} handlers={hasHandlers} resolved={resolved}"
        );
        if (resolved)
            await HandlerInvoker
                .InvokeActorLifecycleAsync(descriptor!, actor, cancellationToken)
                .ConfigureAwait(false);
    }

    private async ValueTask LeaveActorCoreAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        AwaitStateLane(_lane.RunAsync(() => _actorsLeavingForEntrySpot.Add(RuntimeActorId(actor))));
        try
        {
            ValueTask JoinEntryAsync(CancellationToken ct)
            {
                using var suppressed = ZLinkSerialTurn.Suppress();
                return _runtime.JoinActorEntrySpotFromLeaveAsync(NodeRid, actor, ct);
            }

            // Actor ingress uses this same gate. Keep the lifecycle record
            // until membership is decided, and resume its turn through the gate.
            await (
                ZLinkSerialTurn.Current is { } turn
                    ? turn.YieldFrameworkCallAsync(JoinEntryAsync, cancellationToken)
                    : JoinEntryAsync(cancellationToken)
            ).ConfigureAwait(false);
        }
        catch
        {
            AwaitStateLane(
                _lane.RunAsync(() => _actorsLeavingForEntrySpot.Remove(RuntimeActorId(actor)))
            );
            throw;
        }
    }

    private void SignalPerActorMembersDrainedIfNeeded()
    {
        if (PerActorShellRelocationPlan is not null && JoinedActorCount == 0)
            _perActorMembersDrained.TrySetResult();
    }

    private async ValueTask CompleteActorLeftAfterCommittedMembershipCoreAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken,
        bool useSpotScope = false
    )
    {
        if (
            _actorHandlers is not null
            && _actorHandlers.TryResolveLeft(actor.GetType(), out var descriptor)
            && descriptor is not null
        )
            await HandlerInvoker
                .InvokeActorLifecycleAsync(
                    descriptor,
                    actor,
                    request: null,
                    cancellationToken,
                    useSpotScope
                )
                .ConfigureAwait(false);
    }

    private async ValueTask NotifyActorDisconnectedCoreAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        if (
            AwaitStateLane(
                _lane.RunAsync(() => _actorsLeavingForEntrySpot.Remove(RuntimeActorId(actor)))
            )
        )
            return;

        if (
            _actorHandlers is not null
            && _actorHandlers.TryResolveDisconnected(actor.GetType(), out var descriptor)
            && descriptor is not null
        )
            await HandlerInvoker
                .InvokeActorLifecycleAsync(descriptor, actor, cancellationToken)
                .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkSpotActorJoinResult> InvokeActorJoinAsync(
        ZLinkSpotActorJoinDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        return await HandlerInvoker
            .InvokeActorJoinAsync(descriptor, actor.Context.ActorId, request, cancellationToken)
            .ConfigureAwait(false);
    }

    private static ZLinkActorId RuntimeActorId(IZLinkActor actor) =>
        ZLinkActorId.FromBoundary(actor.Context.ActorId, nameof(actor));

    private sealed class ActorJoinCallState(
        IZLinkActor actor,
        ZLinkMessage request,
        ZLinkSpotActorJoinDescriptor descriptor
    )
    {
        public IZLinkActor Actor { get; } = actor;

        public ZLinkMessage Request { get; } = request;

        public ZLinkSpotActorJoinDescriptor Descriptor { get; } = descriptor;

        public ZLinkSpotActorJoinResult Result { get; set; }

        /// <summary>Ends with the lifecycle item, also when the caller stopped waiting for it.</summary>
        public TaskCompletionSource Ended { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool CommitStarted
        {
            get => Volatile.Read(ref _commitStarted);
            set => Volatile.Write(ref _commitStarted, value);
        }

        private bool _commitStarted;
    }

    private sealed class ActorJoinAdmissionCallState(
        string actorId,
        ZLinkMessage request,
        ZLinkSpotActorJoinDescriptor descriptor
    )
    {
        public string ActorId { get; } = actorId;

        public ZLinkMessage Request { get; } = request;

        public ZLinkSpotActorJoinDescriptor Descriptor { get; } = descriptor;

        public ZLinkSpotActorJoinResult Result { get; set; }
    }
}
