using Zlink.Framework.Runtime.Identifiers;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed partial class ZLinkActorSessionManager(
    ZLinkFrameworkRuntime runtime,
    IServiceProvider services,
    Func<IZLinkBackendSpotNode?> getActorSpotNode,
    ZLinkLocationLifecycle? locationLifecycle,
    IZLinkBoundSessionService boundSessionService,
    Func<string, ZLinkActivationConcurrencyAdmission?>? getActivationAdmission = null
)
{
    internal readonly ZLinkActorSessionRegistry _actorSessions = new(
        services,
        runtime.LogActorHandoff,
        runtime.Registration.DefaultRequestTimeout + runtime.Registration.DefaultRequestTimeout,
        timeProvider: runtime.Registration.TimeProvider,
        sourceMembershipTiming: (
            runtime.Registration.Locations.Options.MessageFollowDuration,
            runtime.Registration.DefaultRequestTimeout
        )
    );

    private ZLinkLocationLifecycle? LocationLifecycle { get; } = locationLifecycle;
    private readonly object _relocationDiscardGate = new();
    private int _relocationDiscardTrackingDepth;
    private readonly HashSet<ZLinkActorRuntimeState> _relocationDiscardedActors = new(
        ReferenceEqualityComparer.Instance
    );

    private ZLinkActorCreationCoordinator? _actorCreationInitialized;
    private ZLinkActorDispatchRouter? _dispatchRouterInitialized;

    private ZLinkActorCreationCoordinator ActorCreation =>
        _actorCreationInitialized ??= new ZLinkActorCreationCoordinator(
            runtime,
            services,
            getActorSpotNode,
            LocationLifecycle?.ActorOwnership,
            EnsureActorContext,
            BindActorContext,
            ExecuteActorTeardownAttemptAsync,
            getActivationAdmission
        );

    private ZLinkActorDispatchRouter DispatchRouter =>
        _dispatchRouterInitialized ??= new ZLinkActorDispatchRouter(
            runtime,
            _actorSessions,
            BindActorContext
        );

    internal ZLinkActorRuntimeState[] SnapshotStates() => _actorSessions.Snapshot();

    internal IDisposable BeginRelocationDiscardTracking()
    {
        lock (_relocationDiscardGate)
        {
            if (++_relocationDiscardTrackingDepth == 1)
                _relocationDiscardedActors.Clear();
        }
        return new RelocationDiscardTrackingScope(this);
    }

    internal void TryRecordRelocationDiscard(ZLinkActorRuntimeState state)
    {
        lock (_relocationDiscardGate)
        {
            if (_relocationDiscardTrackingDepth > 0)
                _relocationDiscardedActors.Add(state);
        }
    }

    internal ZLinkActorRuntimeState[] SnapshotDiscardedDuringRelocation()
    {
        lock (_relocationDiscardGate)
            return _relocationDiscardedActors.ToArray();
    }

    private sealed class RelocationDiscardTrackingScope(ZLinkActorSessionManager owner) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            lock (owner._relocationDiscardGate)
            {
                if (owner._relocationDiscardTrackingDepth > 0
                    && --owner._relocationDiscardTrackingDepth == 0)
                    owner._relocationDiscardedActors.Clear();
            }
        }
    }

    internal ValueTask<ZLinkActorRuntimeState[]> SnapshotStatesAsync() =>
        _actorSessions.SnapshotAsync();

    internal async ValueTask InvalidateSpotActorRuntimeAsync(ZLinkSpotActivation activation)
    {
        var failures = new ZLinkFailureCollector();
        // Runtime placement owns local membership, including Actors absent
        // from the Spot's published application membership registry.
        foreach (var state in await SnapshotStatesAsync().ConfigureAwait(false))
            if (ReferenceEquals(state.Activation, activation))
                await failures
                    .CaptureAsync(() =>
                        state.InvalidateRuntimeGenerationAfterDispatchesAsync(activation)
                    )
                    .ConfigureAwait(false);
        failures.ThrowIfAny();
    }

    internal ValueTask DeactivateActorOnOwnershipLossAsync(ZLinkActorRuntimeState state) =>
        ZLinkLocationRuntime.IsRelocationLifecycleOwned(state)
            ? ValueTask.CompletedTask
            : DiscardLocationExecutionAsync(state);

    internal ValueTask DiscardLocationExecutionAsync(ZLinkActorRuntimeState state) =>
        DiscardLocationExecutionAsync(state, onDetached: null);

    internal async ValueTask DiscardLocationExecutionAsync(
        ZLinkActorRuntimeState state,
        Action<Exception?>? onDetached
    )
    {
        // Capture this generation before dispatches drain. Forced stop can terminate
        // the destroy request while the transport is still open for local cleanup.
        var outboundStop = runtime.OutboundStopToken;
        var bound = false;
        ZLinkActorBoundSession session = default;
        ZLinkBackendActorRef? nativeActor;
        IZLinkActor? instance;
        ZLinkSpotActivation? parent;
        Task? invalidation = null;
        Exception? detachError = null;
        try
        {
            state.MarkDiscardedByExecutionRightLoss();
            state.FenceRuntimeGeneration();
            TryRecordRelocationDiscard(state);
            bound = state.TryGetBoundSession(out session);
            nativeActor = state.NativeActorRef;
            instance = state.Actor;
            parent = state.Activation;
            if (bound)
                runtime.RemoveActorSessionBinding(state.ActorId, session.BindingToken);
            _actorSessions.RemoveIfCurrent(state.RuntimeActorId, state);
            if (instance is not null)
                runtime.ForgetDiscardedActorMembership(
                    instance,
                    parent,
                    nativeActor?.NodeRid ?? default
                );
            // Start invalidation before native disposal so mailbox and handlers always close even
            // if native disposal fails unexpectedly.
            invalidation = state
                .InvalidateRuntimeGenerationAfterDispatchesAsync(expectedActivation: null)
                .AsTask();
            if (nativeActor is { } native && getActorSpotNode() is { } node)
            {
                try
                {
                    await DestroyNativeActorAttemptAsync(node, native, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException error)
                    when (ZLinkLocationRuntime.IsExpectedDiscardTransportShutdown(
                            error,
                            outboundStop
                        )
                    ) { }
            }
        }
        catch (Exception error)
        {
            detachError = error;
        }
        finally
        {
            onDetached?.Invoke(detachError);
            try
            {
                await runtime.MarkLocalDetachedAsync(state, detachError).ConfigureAwait(false);
            }
            catch (Exception markError)
            {
                detachError = detachError is null
                    ? markError
                    : new AggregateException(detachError, markError);
            }
        }
        if (invalidation is not null)
        {
            try
            {
                await invalidation.ConfigureAwait(false);
            }
            catch (Exception invError)
            {
                if (detachError is null)
                    throw;
                throw new AggregateException(detachError, invError);
            }
        }
        if (detachError is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(detachError).Throw();
    }

    internal int CountActiveActors(string meshName) => _actorSessions.CountActive(meshName);

    public async ValueTask<CreateActorResult> CreateAndBindActorAsync(
        string actorId,
        string actorType,
        CancellationToken cancellationToken = default
    )
    {
        return await CreateAndBindActorAsync(
                actorId,
                actorType,
                ZLinkMessage.Empty,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<CreateActorResult> CreateAndBindActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        CancellationToken cancellationToken = default
    )
    {
        return await CreateAndBindActorAsync(
                actorId,
                actorType,
                createRequest,
                false,
                ZLinkActorClaimMode.NewOwner,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<CreateActorResult> CreateAndBindActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        ZLinkActorClaimMode claimMode,
        CancellationToken cancellationToken = default
    )
    {
        return await CreateAndBindActorAsync(
                actorId,
                actorType,
                createRequest,
                false,
                claimMode,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<CreateActorResult> RelocateAndBindActorAsync(
        string actorId,
        string actorType,
        ZLinkObjectRelocationRegistration relocation,
        ReadOnlyMemory<byte> relocationState,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkActorClaimMode claimMode,
        bool publishActorRef,
        CancellationToken cancellationToken = default
    )
    {
        var state = _actorSessions.GetOrCreate(ZLinkActorId.FromBoundary(actorId, nameof(actorId)));
        return await ActorCreation
            .RelocateAndBindActorAsync(
                state,
                actorId,
                actorType,
                relocation,
                relocationState,
                objectGeneration,
                authorityOwnerGeneration,
                claimMode,
                publishActorRef,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<CreateActorResult> PrepareReservedActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        CancellationToken cancellationToken,
        long? creationTerm = null,
        long? createdAttempt = null
    )
    {
        await runtime
            .AwaitLocalDiscardAsync(ZLinkAuthorityKeyCodec.EncodeActor(actorId), cancellationToken)
            .ConfigureAwait(false);
        var id = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        var state = _actorSessions.GetOrCreate(id);
        // A new reservation can reach this owner after the Closing Delete
        // commits and before its destroy removes the old registry entry.
        if (state.IsTeardownPending || state.ContextInvalidated)
        {
            await state
                .WaitForPriorDestroyAsync(objectGeneration, cancellationToken)
                .ConfigureAwait(false);
            state = _actorSessions.GetOrCreate(id);
        }
        await PrepareRetiredSourceForActivationAsync(state, cancellationToken)
            .ConfigureAwait(false);
        return await ActorCreation
            .PrepareReservedActorAsync(
                state,
                actorId,
                actorType,
                createRequest,
                objectGeneration,
                authorityOwnerGeneration,
                cancellationToken,
                creationTerm,
                createdAttempt
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<CreateActorResult> EnsureProvisionalActorAsync(
        string actorId,
        string actorType,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        var state = _actorSessions.GetOrCreate(ZLinkActorId.FromBoundary(actorId, nameof(actorId)));
        await PrepareRetiredSourceForActivationAsync(state, cancellationToken)
            .ConfigureAwait(false);
        return await ActorCreation
            .EnsureProvisionalActorAsync(
                state,
                actorId,
                actorType,
                objectGeneration,
                authorityOwnerGeneration,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal void PublishReservedActor(string actorId)
    {
        if (
            _actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var state
            )
        )
            state.PublishReservedCreation();
    }

    public async ValueTask<CreateActorResult> CreateActorAsync(
        string actorId,
        string actorType,
        CancellationToken cancellationToken = default
    )
    {
        return await CreateActorAsync(actorId, actorType, ZLinkMessage.Empty, cancellationToken)
            .ConfigureAwait(false);
    }

    public async ValueTask<CreateActorResult> CreateActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        CancellationToken cancellationToken = default
    )
    {
        return await CreateAndBindActorAsync(
                actorId,
                actorType,
                createRequest,
                true,
                ZLinkActorClaimMode.NewOwner,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public ValueTask<IZLinkActor?> FindActorAsync(
        string actorId,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(
            _actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var state
            ) && !state.IsDispatchBlocked
                ? state.Actor
                : null
        );
    }

    public bool TryGetCreatedActor(string actorId, string actorType, out IZLinkActor actor)
    {
        actor = null!;
        if (!TryGetCreatedActorState(actorId, actorType, out var state))
            return false;

        actor = state.Actor!;
        return true;
    }

    internal ValueTask<Action> RegisterSourceMembershipNoticeAsync(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    ) => _actorSessions.RegisterSourceMembershipNoticeAsync(notice);

    internal ValueTask SealSourceMembershipNoticeAsync(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice,
        ZLinkActorHandoffState handoff,
        IDisposable shutdownToken
    ) => _actorSessions.SealSourceMembershipNoticeAsync(notice, handoff, shutdownToken);

    internal ValueTask<Task<ZLinkActorSessionRegistry.SourceMembershipReceipt?>?> ObserveSourceMembershipReceiptAsync(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    ) => _actorSessions.ObserveSourceMembershipReceiptAsync(notice);

    internal void DiscardSourceMembershipNotice(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    ) => _actorSessions.DiscardSourceMembershipNotice(notice);

    internal async ValueTask ConfirmSourceMembershipCommitAsync(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    )
    {
        var ready = await _actorSessions
            .ConfirmSourceMembershipCommitAsync(notice)
            .ConfigureAwait(false);
        // The source must still retire the member before its shell can finish closing.
        if (ready is not null)
            _ = SubmitSourceMembershipCallbackAsync(ready);
    }

    internal async Task SubmitSourceMembershipLeaveAsync(
        RoutingId sender,
        ulong senderGeneration,
        Pb.ActorLeft command
    )
    {
        try
        {
            var (matched, ready) = await _actorSessions
                .ReceiveSourceMembershipNoticeAsync(sender, senderGeneration, command)
                .ConfigureAwait(false);
            if (ready is not null)
                await SubmitSourceMembershipCallbackAsync(ready).ConfigureAwait(false);
            else if (!matched)
                runtime.LogActorHandoff(
                    $"source_leave_unmatched actor={command.ActorId} sender={sender} generation={senderGeneration} reason=no_pending_match_or_already_received"
                );
        }
        catch (Exception failure)
        {
            runtime.ErrorSink.ReportRuntimeTaskException(
                nameof(SubmitSourceMembershipLeaveAsync),
                failure
            );
        }
    }

    private async ValueTask SubmitSourceMembershipCallbackAsync(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    )
    {
        try
        {
            if (notice.UserSpot is { } spot)
                await spot.SubmitMigratedActorLeftAsync(notice.Actor).ConfigureAwait(false);
            else if (notice.EntrySpot is { } entry)
                entry.SubmitMigratedActorLeft(notice.Actor);
            else
                runtime.LogActorHandoff(
                    $"source_leave_spot_missing actor={notice.ActorRef.ActorId} sender={notice.TargetNodeRid} generation={notice.TargetNodeGeneration}"
                );
        }
        catch (Exception failure)
        {
            runtime.ErrorSink.ReportRuntimeTaskException(
                nameof(SubmitSourceMembershipLeaveAsync),
                failure
            );
        }
    }

    public bool TryGetCreatedActorState(string actorId, out ZLinkActorRuntimeState state)
    {
        state = null!;
        if (
            !_actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var existingState
            )
            || existingState.IsDispatchBlocked
            || existingState.Actor is null
        )
            return false;

        state = existingState;
        return true;
    }

    public bool TryGetCreatedActorState(
        string actorId,
        string actorType,
        out ZLinkActorRuntimeState state
    )
    {
        state = null!;
        if (
            !_actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var existingState
            )
            || existingState.IsDispatchBlocked
            || existingState.Actor is null
        )
            return false;

        if (
            existingState.ActorType is not null
            && !string.Equals(existingState.ActorType, actorType, StringComparison.Ordinal)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.TypeMismatch,
                $"Actor '{actorId}' already uses actor type '{existingState.ActorType}', not '{actorType}'."
            );

        state = existingState;
        return true;
    }

    private async ValueTask<CreateActorResult> CreateAndBindActorAsync(
        string actorId,
        string actorType,
        ZLinkMessage createRequest,
        bool failIfExists,
        ZLinkActorClaimMode claimMode,
        CancellationToken cancellationToken
    )
    {
        var state = _actorSessions.GetOrCreate(ZLinkActorId.FromBoundary(actorId, nameof(actorId)));
        return await ActorCreation
            .CreateAndBindActorAsync(
                state,
                actorId,
                actorType,
                createRequest,
                failIfExists,
                claimMode,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask SubmitActorByIdAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken,
        Action? releaseIngress
    )
    {
        await DispatchRouter
            .SubmitByIdAsync(actorId, header, payload, cancellationToken, releaseIngress)
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkActorReply> SubmitActorForReplyAsync(
        string actorId,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken = default,
        Action<ZLinkActorReply>? registerReply = null
    )
    {
        return await DispatchRouter
            .SubmitForReplyAsync(
                actorId,
                header,
                payload,
                relocationReplay,
                cancellationToken,
                registerReply
            )
            .ConfigureAwait(false);
    }

    internal ValueTask<ZLinkActorReply> SubmitActorForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        Action<ZLinkActorReply>? registerReply = null,
        TimeSpan? requestDeadline = null
    )
    {
        return DispatchRouter.SubmitForReplyAsync(
            actor,
            state,
            header,
            payload,
            relocationReplay,
            cancellationToken,
            sourceSessionRid,
            registerReply,
            requestDeadline
        );
    }

    public async ValueTask SubmitActorAsync(
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken = default
    )
    {
        await DispatchRouter
            .Async(actor, header, payload, relocationReplay, cancellationToken)
            .ConfigureAwait(false);
    }

    internal ValueTask SubmitActorAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState state,
        ZlinkStreamHeader header,
        Message payload,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        return DispatchRouter.Async(
            actor,
            state,
            header,
            payload,
            relocationReplay,
            cancellationToken,
            sourceSessionRid
        );
    }

    public async ValueTask NotifyDisconnectedByIdAsync(
        string actorId,
        CancellationToken cancellationToken = default,
        bool callerOwnsDispatchTurn = false
    )
    {
        await DispatchRouter
            .NotifyDisconnectedByIdAsync(actorId, cancellationToken, callerOwnsDispatchTurn)
            .ConfigureAwait(false);
    }

    private ZLinkActorContext BindActorContext(IZLinkActor actor, ZLinkActorRuntimeState state)
    {
        var assignedActor = state.BindActorInstance(actor);

        var context = EnsureActorContext(state);
        if (!ReferenceEquals(actor.Context, context))
            throw new InvalidOperationException(
                $"Actor '{actor.Context.ActorId}' must expose the context provided by its factory."
            );

        if (state.TryBeginActorConfiguration())
        {
            try
            {
                actor.Configure();
            }
            catch
            {
                state.RollBackActorConfiguration(assignedActor);

                throw;
            }
        }

        return context;
    }

    private ZLinkActorContext EnsureActorContext(ZLinkActorRuntimeState state)
    {
        var actorType =
            state.ActorType
            ?? throw new InvalidOperationException(
                $"Actor '{state.ActorId}' does not have a registered actor type."
            );
        var meshName =
            ZLinkActorDrainCoordinator.ResolveMeshName(runtime.Registration, actorType)
            ?? throw new InvalidOperationException(
                $"Actor '{state.ActorId}' does not belong to a registered RouteMesh."
            );
        var objectGeneration =
            state.NativeActorRef?.Generation
            ?? throw new InvalidOperationException(
                $"Actor '{state.ActorId}' does not have an object generation."
            );
        return state.GetOrCreateContext(() =>
            new ZLinkActorContext(
                runtime,
                state,
                meshName,
                objectGeneration,
                state.SpotId,
                boundSessionService
            )
        );
    }

    public ZLinkActorRuntimeState GetOrCreateState(string actorId)
    {
        return _actorSessions.GetOrCreate(ZLinkActorId.FromBoundary(actorId, nameof(actorId)));
    }

    internal ValueTask<ZLinkActorRuntimeState> GetOrCreateStateAsync(string actorId) =>
        _actorSessions.GetOrCreateAsync(ZLinkActorId.FromBoundary(actorId, nameof(actorId)));

    internal bool TryGetState(string actorId, out ZLinkActorRuntimeState state)
    {
        return _actorSessions.TryGet(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            out state!
        );
    }

    internal ValueTask ResetGenerationAsync(
        CancellationToken cancellationToken = default,
        Action<Exception>? detachedCleanupFailure = null,
        Func<Task, ValueTask>? join = null
    )
    {
        return _actorSessions.ResetGenerationAsync(cancellationToken, detachedCleanupFailure, join);
    }

    internal ValueTask ResetBoundSessionGenerationAsync() => boundSessionService.ResetAsync();
}
