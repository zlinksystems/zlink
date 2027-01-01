using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Host;

internal sealed partial class ZLinkFrameworkRuntime
{
    internal IZLinkLocationRepository RequireObjectLocationStore() =>
        Registration.Locations.ResolveStore()
        ?? throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotConfigured,
            "Location Store is not configured."
        );

    internal ZLinkSpotNodeRuntime ResolveActorCreationSource(string? meshName)
    {
        var source = FindActorCreationSource(meshName, out var candidateCount);
        if (source is not null)
            return source;
        throw new ZLinkFrameworkException(
            candidateCount == 0
                ? meshName is null
                    ? ZLinkFrameworkErrorKind.NotConfigured
                    : ZLinkFrameworkErrorKind.NotFound
                : ZLinkFrameworkErrorKind.InvalidOperation,
            candidateCount == 0
                ? meshName is null
                    ? "No object client MeshNode is registered."
                    : $"Object MeshNode '{meshName}' is not registered."
                : "More than one object client MeshNode is registered; InMesh is required."
        );
    }

    internal ZLinkSpotNodeRuntime? FindActorCreationSource(string? meshName, out int candidateCount)
    {
        var state = GetOrStartState();
        var candidates = AwaitStateLane(
            state.RunStateAsync(() =>
                state
                    .SpotNodes.Values.Where(node =>
                        node.Registration.ObjectRoleSelected
                        && (
                            meshName is null
                            || string.Equals(
                                node.Registration.SpotMeshChannelName
                                    ?? node.Registration.SpotNodeName,
                                meshName,
                                StringComparison.Ordinal
                            )
                        )
                    )
                    .ToArray()
            )
        );
        candidateCount = candidates.Length;
        return candidateCount == 1 ? candidates[0] : null;
    }

    public IZLinkSpotCreateCall Create(string spotType)
    {
        var stableType = RequireSpotType(spotType);
        return new ZLinkSpotCreateCall(
            Registration.DefaultRequestTimeout,
            (mesh, request, timeout, cancellation) =>
                SubmitUserSpotAsync(
                    stableType,
                    Guid.NewGuid().ToString("D"),
                    mesh,
                    request,
                    timeout,
                    false,
                    cancellation
                )
        );
    }

    public IZLinkSpotGetOrCreateCall GetOrCreate(string spotId, string spotType)
    {
        var stableType = RequireSpotType(spotType);
        ZLinkSpotId.RequireCallerProvided(spotId, nameof(spotId));
        return new ZLinkSpotGetOrCreateCall(
            Registration.DefaultRequestTimeout,
            (mesh, request, timeout, cancellation) =>
                SubmitUserSpotAsync(stableType, spotId, mesh, request, timeout, true, cancellation)
        );
    }

    private async ValueTask<ZLinkSpotCreateResult> SubmitUserSpotAsync(
        string stableType,
        string spotId,
        string? meshName,
        ZLinkMessage request,
        TimeSpan timeout,
        bool joinExisting,
        CancellationToken cancellationToken
    )
    {
        using var lease = _drainAdmission.EnterSpotAdmission();
        using var operation = (await AdmitOperationAsync().ConfigureAwait(false)).Enter();
        return await _spots
            .CreateByStableTypeAsync(
                stableType,
                spotId,
                meshName,
                request,
                timeout,
                joinExisting,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ZLinkSpotPublisherBundle GetSpotPublisherBundle(string channelName)
    {
        var nodeRuntime = AwaitStateLane(ResolveRouteMeshNodeForChannelAsync(channelName));
        return nodeRuntime.GetOrCreatePublisherBundle(channelName);
    }

    public ValueTask<ZLinkSpotCreateResult> CreateAsync<TSpot>(
        CancellationToken cancellationToken = default
    )
        where TSpot : IZLinkSpot
    {
        return CreateAsync<TSpot>(ZLinkMessage.Empty, cancellationToken);
    }

    public async ValueTask<ZLinkSpotCreateResult> CreateAsync<TSpot>(
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
        where TSpot : IZLinkSpot
    {
        using var lease = _drainAdmission.EnterSpotAdmission();
        using var operation = (await AdmitOperationAsync().ConfigureAwait(false)).Enter();
        return await _spots
            .CreateAsync(GetOrStartState(), typeof(TSpot), request, cancellationToken)
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkSpotCreateResult> GetOrCreateAsync<TSpot>(
        string spotId,
        ZLinkMessage request,
        CancellationToken cancellationToken = default
    )
        where TSpot : IZLinkSpot
    {
        ZLinkSpotId.RequireCallerProvided(spotId, nameof(spotId));
        using var lease = _drainAdmission.EnterSpotAdmission();
        using var operation = (await AdmitOperationAsync().ConfigureAwait(false)).Enter();
        return await _spots
            .GetOrCreateAsync(GetOrStartState(), typeof(TSpot), spotId, request, cancellationToken)
            .ConfigureAwait(false);
    }

    public ValueTask<ZLinkSpotCreateResult> GetOrCreateAsync<TSpot>(
        string spotId,
        CancellationToken cancellationToken = default
    )
        where TSpot : IZLinkSpot
    {
        return GetOrCreateAsync<TSpot>(spotId, ZLinkMessage.Empty, cancellationToken);
    }

    ValueTask<SpotRef?> IZLinkSpotManager.FindAsync(
        string spotId,
        CancellationToken cancellationToken
    ) => ZLinkCompletionDispatcher.DeliverLifecycle(FindAsync(spotId, cancellationToken));

    internal async ValueTask<SpotRef?> FindAsync(
        string spotId,
        CancellationToken cancellationToken = default
    )
    {
        using var operation = EnterOperationalRead();
        return await _spots.ResolveAsync(spotId, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<ZLinkSpotInfo>> ListAsync(
        CancellationToken cancellationToken = default
    )
    {
        using var operation = (await AdmitOperationAsync().ConfigureAwait(false)).Enter();
        return await _spots.ListAsync(GetOrStartState(), cancellationToken).ConfigureAwait(false);
    }

    ValueTask<bool> IZLinkSpotManager.CloseAsync(
        SpotRef spot,
        CancellationToken cancellationToken
    ) => ZLinkCompletionDispatcher.DeliverLifecycle(CloseAsync(spot, cancellationToken));

    internal async ValueTask<bool> CloseAsync(
        SpotRef spot,
        CancellationToken cancellationToken = default
    )
    {
        using var operation = (
            await AdmitOperationAsync(allowDuringRelocation: true).ConfigureAwait(false)
        ).Enter();
        return await _spots
            .CloseAsync(GetOrStartState(), spot, cancellationToken)
            .ConfigureAwait(false);
    }

    internal ValueTask<bool> CloseCurrentSpotAsync(
        ZLinkSpotActivation activation,
        CancellationToken cancellationToken
    )
    {
        return _spots.CloseFromContextAsync(GetOrStartState(), activation, cancellationToken);
    }

    private static string RequireSpotType(string value)
    {
        if (
            string.IsNullOrWhiteSpace(value)
            || System.Text.Encoding.UTF8.GetByteCount(value) > byte.MaxValue
            || value.Contains('\0')
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Spot type must be 1..255 UTF-8 bytes without NUL."
            );
        return value;
    }

    internal IZLinkBackendSpotNode? GetActorSpotNode()
    {
        return GetActorSpotNodeRuntime()?.Node;
    }

    internal void SetActivationConcurrency(string meshName, int active)
    {
        _autoConnect?.SetLocalActivationConcurrency(meshName, active);
    }

    internal ZLinkSpotNodeRuntime? GetActorSpotNodeRuntime(string? actorType = null)
    {
        var state = _state;
        if (state is null)
            return null;
        if (actorType is not null)
            return AwaitStateLane(
                state.RunStateAsync(() =>
                    state.SpotNodes.Values.SingleOrDefault(node =>
                        node.Registration.Router is not null
                        && node.Registration.ActorFactories.ContainsKey(actorType)
                    )
                )
            );

        return AwaitStateLane(
            state.RunStateAsync(() =>
                state.SpotNodes.Values.SingleOrDefault(static node =>
                    node.Registration.Router is not null
                    && node.Registration.ActorFactories.Count > 0
                )
            )
        );
    }

    /// <summary>Any router-capable node, or null before startup — the
    /// bound-session relay planes live on the router plane even on hosts
    /// without local actor factories (a session host binding remote actors).</summary>
    internal IZLinkBackendSpotNode? GetRouterSpotNodeOrNull()
    {
        var state = _state;
        return state is null
            ? null
            : AwaitStateLane(
                state.RunStateAsync(() =>
                    state
                        .SpotNodes.Values.FirstOrDefault(static node =>
                            node.Registration.Router is not null
                        )
                        ?.Node
                )
            );
    }

    internal ZLinkSpotNodeRuntime? MonitoringMeshNodeRuntime(string meshName) =>
        _state?.SpotNodes.GetValueOrDefault(
            ZLinkSpotNodeName.FromBoundary(meshName, nameof(meshName))
        );

    /// <summary>The registered MeshNode for a physical mesh. ChannelName
    /// select-one calls (IZLinkRouteClient) submit through this node's entry
    /// spot so weight, ready and drain admission stay Core-owned (spec 11 §3).</summary>
    /// <remarks>SpotNodes is written only while the state is created, before
    /// the Running publication that <see cref="GetOrStartState"/> reads, so a
    /// send reads it without a state-lane turn (spec 08 §3 E2).</remarks>
    internal ZLinkSpotNodeRuntime GetMeshNodeRuntime(string meshName) =>
        GetOrStartState().SpotNodes.TryGetValue(meshName, out var nodeRuntime)
            ? nodeRuntime
            : throw new ZLinkConfigurationException($"RouteMesh '{meshName}' is not registered.");

    internal ZLinkServiceWireCodec.RequestSourceFence LocalRelaySource(
        string meshName,
        RoutingId nodeRid
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        var state = GetOrStartState();
        var node =
            state.SpotNodes.TryGetValue(meshName, out var byKey)
            && ResolveSpotNodeMeshName(byKey) == meshName
            && byKey.Node.RoutingId == nodeRid
                ? byKey
                : state.SpotNodes.Values.SingleOrDefault(candidate =>
                    ResolveSpotNodeMeshName(candidate) == meshName
                    && candidate.Node.RoutingId == nodeRid
                );
        return node is not null
            ? node.LocalRequestSource
            : throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"MeshNode '{meshName}'/'{nodeRid}' is not hosted by this runtime."
            );
    }

    internal ZLinkSpotNodeRuntime? TryFindMeshNodeRuntime(string? meshName)
    {
        var state = GetOrStartState();
        if (string.IsNullOrWhiteSpace(meshName))
            return state.SpotNodes.Count == 1 ? state.SpotNodes.Values.First() : null;
        return state.SpotNodes.TryGetValue(meshName, out var nodeRuntime) ? nodeRuntime : null;
    }

    internal ZLinkSpotNodeRuntime FindMeshNodeRuntime(string? meshName)
    {
        if (TryFindMeshNodeRuntime(meshName) is { } nodeRuntime)
            return nodeRuntime;
        if (!string.IsNullOrWhiteSpace(meshName))
            throw new ZLinkConfigurationException($"RouteMesh '{meshName}' is not registered.");
        var state = GetOrStartState();
        throw new ZLinkConfigurationException(
            state.SpotNodes.Count == 0
                ? "No MeshNode is registered on this host."
                : "MeshName is required when multiple MeshNodes are registered on this host."
        );
    }

    internal ZLinkRelocationReplyCompletion CompleteRelocationReply(
        ZLinkSpotNodeRuntime physicalSource,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> payload
    )
    {
        if (physicalSource.LocalSessionOwner is not { } source)
            return default;
        foreach (var node in GetOrStartState().SpotNodes.Values)
        {
            var completion = node.Node.RequestOperations.TryCompleteRelocationReply(
                relay,
                payload,
                source
            );
            if (completion.State != ZLinkRelocationReplyCompletionState.NotFound)
                return completion;
        }
        // The receiving MeshNode supplies its current fence when no registry owns the operation.
        return physicalSource.Node.RequestOperations.TryCompleteRelocationReply(relay, payload);
    }

    internal ValueTask<ZLinkSpotNodeRuntime> GetMeshNodeRuntimeAsync(string meshName)
    {
        try
        {
            return ValueTask.FromResult(GetMeshNodeRuntime(meshName));
        }
        catch (Exception failure)
        {
            return ValueTask.FromException<ZLinkSpotNodeRuntime>(failure);
        }
    }

    internal ValueTask<ZLinkSpotNodeRuntime> ResolveRouteMeshNodeForChannelAsync(string channelName)
    {
        var state = GetOrStartState();
        return state.RunStateAsync(() =>
        {
            if (state.RouteMeshNodesByChannel.TryGetValue(channelName, out var nodeRuntime))
                return nodeRuntime;

            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"No process-local RouteMesh or ClientServer client is registered for ChannelName '{channelName}'."
            );
        });
    }

    internal ZLinkSpotNodeRuntime GetActorClientSpotNodeRuntime()
    {
        var state = GetOrStartState();
        return AwaitStateLane(
            state.RunStateAsync(() =>
            {
                return state.SpotNodes.Values.FirstOrDefault(static node =>
                        node.Registration.Router is not null
                    )
                    ?? throw new ZLinkConfigurationException(
                        "Actor client requires a router-capable SPOT node."
                    );
            })
        );
    }

    internal ValueTask<bool> TrySubmitEntrySpotActorAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState runtimeState,
        ZlinkStreamHeader header,
        Message payload,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid
    )
    {
        return ExecuteOperationAsync(
            () =>
            {
                var state = GetOrStartState();
                return _spots.EntrySpotActors.TryAsync(
                    state,
                    actor,
                    header,
                    payload,
                    cancellationToken,
                    sourceSessionRid
                );
            },
            boundExecution: true
        );
    }

    internal ValueTask<EntrySpotActorReplyDispatchResult> TrySubmitEntrySpotActorForReplyAsync(
        IZLinkActor actor,
        ZLinkActorRuntimeState runtimeState,
        ZlinkStreamHeader header,
        Message payload,
        bool callerOwnsDispatchTurn,
        bool relocationReplay,
        CancellationToken cancellationToken,
        RoutingId? sourceSessionRid,
        TimeSpan? requestDeadline = null
    )
    {
        return ExecuteOperationAsync(
            () =>
            {
                var state = GetOrStartState();
                return _spots.EntrySpotActors.TrySubmitForReplyAsync(
                    state,
                    actor,
                    runtimeState,
                    header,
                    payload,
                    callerOwnsDispatchTurn,
                    relocationReplay,
                    cancellationToken,
                    sourceSessionRid,
                    requestDeadline
                );
            },
            boundExecution: true
        );
    }

    internal async ValueTask<ZLinkActorCreateResponse> NotifyEntrySpotActorCreatedAsync(
        IZLinkActor actor,
        RoutingId? targetNodeRid = null,
        CancellationToken cancellationToken = default
    )
    {
        return await NotifyEntrySpotActorCreatedAsync(
                actor,
                ZLinkMessage.Empty,
                targetNodeRid,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkActorCreateResponse> NotifyEntrySpotActorCreatedAsync(
        IZLinkActor actor,
        ZLinkMessage createRequest,
        RoutingId? targetNodeRid = null,
        CancellationToken cancellationToken = default,
        bool durableCreation = false
    )
    {
        using var operation = (await AdmitOperationAsync().ConfigureAwait(false)).Enter();
        if (_state is null)
            return ZLinkActorCreateResponse.Accept();

        return await _spots
            .EntrySpotActors.NotifyCreatedAsync(
                _state,
                actor,
                createRequest,
                targetNodeRid,
                cancellationToken,
                durableCreation
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Runs OnJoinedActor once for a membership that has already committed. Its failure is recorded
    /// and does not change the committed result (Actor membership §4). The callback sees the stop of
    /// its Spot, not the deadline of the move. A callback that this stop canceled throws, and the
    /// caller decides: a Join goes on, a relocation notifies again.
    /// </summary>
    internal async ValueTask NotifyCommittedJoinAsync(
        IZLinkActor actor,
        string spotId,
        ZLinkDispatchErrorSurface surface,
        Func<CancellationToken, ValueTask> callback,
        CancellationToken stopToken
    )
    {
        try
        {
            await callback(stopToken).ConfigureAwait(false);
        }
        catch (Exception failure)
            when (failure is not OperationCanceledException || !stopToken.IsCancellationRequested)
        {
            if (Flow.DispatchErrorsEnabled)
                Flow.TraceDispatchError(
                    new ZLinkDispatchFailure(
                        surface,
                        ZLinkDispatchMessageKind.Control,
                        ZLinkDispatchErrorReason.HandlerException,
                        ZLinkDispatchErrorAction.Drop,
                        "OnJoinedActor",
                        SpotId: spotId,
                        ActorId: actor.Context.ActorId,
                        Exception: failure
                    )
                );
            ErrorSink.ReportUnhandledCallbackException(failure);
        }
    }

    internal async ValueTask<bool> TryNotifyEntrySpotActorDisconnectedAsync(
        IZLinkActor actor,
        RoutingId? targetNodeRid = null,
        CancellationToken cancellationToken = default
    )
    {
        // Accepted disconnect cleanup is infrastructure (Session binding §10).
        // The Actor lifecycle and Spot gate own callback serialization.
        if (_state is null)
            return false;

        return await _spots
            .EntrySpotActors.TryNotifyDisconnectedAsync(
                _state,
                actor,
                targetNodeRid,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<bool> TryNotifyJoinedSpotActorDisconnectedAsync(
        string actorId,
        CancellationToken cancellationToken = default
    )
    {
        if (_state is null)
            return false;

        if (
            _actorSessionManager.TryGetCreatedActorState(actorId, out var actorState)
            && actorState is { Actor: { } actor, LiveActivation: { } activation }
        )
        {
            await activation
                .NotifyActorDisconnectedAsync(actor, cancellationToken)
                .ConfigureAwait(false);
            return true;
        }

        return await _spots
            .TryNotifyJoinedSpotActorDisconnectedAsync(_state, actorId, cancellationToken)
            .ConfigureAwait(false);
    }

    internal ZLinkSpotMonitoringSnapshot GetSpotMonitoringSnapshot(string spotNodeName)
    {
        return ExecuteOperation(() =>
            _spots.GetMonitoringSnapshot(GetOrStartState(), spotNodeName)
        );
    }

    internal ZLinkSpotNodeRuntime GetSpotNodeRuntime(string spotNodeName)
    {
        return ExecuteOperation(() =>
        {
            var state = GetOrStartState();
            return AwaitStateLane(
                state.RunStateAsync(() =>
                    state.SpotNodes.TryGetValue(spotNodeName, out var node)
                        ? node
                        : throw new ZLinkConfigurationException(
                            $"SPOT node '{spotNodeName}' is not registered."
                        )
                )
            );
        });
    }
}
